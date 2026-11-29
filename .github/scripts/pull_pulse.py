#!/usr/bin/env python3
"""Materialize the morning pulse into the site via the ntfy relay.

Why a relay: the cloud pulse run cannot push to GitHub (sandbox egress blocks
api.github.com — verified 2026-07-21) and GitHub Actions cannot read the pulse
agent's private working page (claude.ai serves content only to authenticated
sessions). ntfy.sh is reachable from BOTH sides: the cloud run POSTs signed
JSON payloads to a topic right after publishing, and this script, run on
GitHub Actions shortly after, polls that topic, merges every payload in the
window, and writes durable same-origin files the site page reads:

  pulse.json          the reading copy of the Pulse since 2026-11-29: the last
                      45 editions as markdown (newest first) plus this month's
                      top-three file. The site renders the full edition from it.
  pulse-archive.json  older editions and earlier months' top-three files.
  feed.xml            RSS. One item per Pulse item (guid pulse-YYYY-MM-DD-idx,
                      pubDate 13:15 GMT) and, from 2026-11-29, one "brief" item
                      per edition (guid pulse-YYYY-MM-DD-90) carrying the
                      quiet-day note and the also-noted list, so the feed moves
                      every day the Pulse publishes. Job items (guid jobs-...)
                      written by pull_jobs.py are kept untouched.
  pulse-status.json   {edition_date, quiet, items_today, checked_at, source[, pending]} —
                      lets the page distinguish "ran today, quiet" from
                      "today's run hasn't landed". checked_at updates on every
                      successful poll even when no payload arrived.

Relay payloads (each posted as an ntfy message body):
  item relay   {"kind":"pulse-relay-v1","edition_date":"YYYY-MM-DD","quiet":bool,
                "items":[{"head","link","tag","module","summary","why"}, ...]}
  edition part {"kind":"pulse-edition-part-v1","edition_date":"YYYY-MM-DD",
                "h":<16 hex>,"i":1..n,"n":n,"data":<chunk>}
               The chunks of one (edition_date, h) set, joined in order, are
               base64(zlib(json)) of
               {"kind":"pulse-edition-v1","edition_date","days":[{"date","md"}],
                "top3_month":"YYYY-MM","top3":<markdown>}
               (build-pulse.py --edition writes them; a full edition does not
               fit in one 4 KB ntfy message). An incomplete set is ignored.
               A whole pulse-edition-v1 object is accepted too: the cloud run
               applies its relay-set.json through PULSE_RELAY_FILE and commits
               pulse.json, pulse-archive.json, feed.xml and pulse-status.json.

Payload authentication: if the PULSE_RELAY_SECRET env var is set (repo Actions
secret), payloads must carry sig = sha256(secret + ":" + canonical_json) where
canonical_json is json.dumps of the payload minus its sig key with sort_keys
and (',',':') separators. Unsigned/bad-sig payloads are ignored. When the env
var is absent, sig is not enforced (bootstrap mode) — the relay topic name is
visible in this public repo, so set the secret to shut out spoofed payloads.

Stdlib only. Fail-closed: on poll failure exit nonzero touching nothing.
"""
import json, re, urllib.request, datetime, os, sys, hashlib, zlib, base64

TOPIC = 'pulse-feed-jkl-x8e2rv7q'
POLL = 'https://ntfy.sh/%s/json?poll=1&since=13h' % TOPIC
SITE = 'https://m7tn6mm64d-sudo.github.io/curriculum/'
REPO_ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..'))
FEED_PATH = os.path.join(REPO_ROOT, 'feed.xml')
STATUS_PATH = os.path.join(REPO_ROOT, 'pulse-status.json')
PULSE_PATH = os.path.join(REPO_ROOT, 'pulse.json')
ARCHIVE_PATH = os.path.join(REPO_ROOT, 'pulse-archive.json')
MAX_ITEMS = 90
KEEP_DAYS = 45            # editions kept in pulse.json; older ones move to pulse-archive.json
BRIEF_IDX = 90            # guid index of the per-edition brief item
BRIEF_FROM = '2026-11-29' # no brief items for earlier editions (would flood feed readers)
DATE_RE = re.compile(r'^\d{4}-\d{2}-\d{2}$')


def _xesc(t):
    return t.replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;').replace('"', '&quot;')


def _txt(v, limit=1200):
    """Coerce a payload field to safe text: None -> '', lone surrogates replaced,
    XML-1.0-illegal control chars stripped, trimmed, length-capped."""
    s = '' if v is None else str(v)
    s = s.encode('utf-8', 'replace').decode('utf-8')
    s = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f]', '', s)
    return s.strip()[:limit]


def write_atomic(path, data):
    tmp = path + '.tmp'
    with open(tmp, 'w') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _rfc822(datestr):
    d = datetime.datetime.strptime(datestr, '%Y-%m-%d')
    return d.strftime('%a, %d %b %Y 13:15:00 GMT')


def sig_ok(payload):
    secret = os.environ.get('PULSE_RELAY_SECRET', '')
    if not secret:
        return True  # bootstrap mode: enforcement starts when the repo secret exists
    body = {k: v for k, v in payload.items() if k != 'sig'}
    canon = json.dumps(body, sort_keys=True, separators=(',', ':'))
    want = hashlib.sha256((secret + ':' + canon).encode()).hexdigest()
    ok = payload.get('sig') == want
    if not ok:
        print('rejecting %s payload for %s: bad or missing sig' % (payload.get('kind'), payload.get('edition_date')))
    return ok


def valid(payload):
    """A signed item relay."""
    return isinstance(payload, dict) and payload.get('kind') == 'pulse-relay-v1' \
        and DATE_RE.match(str(payload.get('edition_date', ''))) \
        and sig_ok(payload)


def valid_part(payload):
    """A signed chunk of a full edition."""
    return isinstance(payload, dict) and payload.get('kind') == 'pulse-edition-part-v1' \
        and DATE_RE.match(str(payload.get('edition_date', ''))) \
        and isinstance(payload.get('data'), str) and isinstance(payload.get('i'), int) \
        and isinstance(payload.get('n'), int) and 1 <= payload['i'] <= payload['n'] <= 40 \
        and sig_ok(payload)


def valid_edition(payload):
    """A whole full edition in one payload (the cloud run applies relay-set.json directly
    through PULSE_RELAY_FILE, where the 4 KB ntfy limit does not apply)."""
    return isinstance(payload, dict) and payload.get('kind') == 'pulse-edition-v1' \
        and DATE_RE.match(str(payload.get('edition_date', ''))) \
        and isinstance(payload.get('days'), list) and sig_ok(payload)


def poll_messages():
    """Return every valid payload in the window (item relays and edition parts), oldest first.

    All of them, not just the newest: the cloud run re-sends earlier days that
    are missing from feed.xml (backfill) just before today's relay, and each
    must land. Merging is idempotent, so re-processing a payload on a later
    poll is harmless.

    Test hook: if PULSE_RELAY_FILE is set, read the payload (or a JSON list of
    payloads) from that file instead of polling — lets the merge path be
    exercised without posting fabricated items to the live topic.
    """
    ok = lambda p: valid(p) or valid_part(p) or valid_edition(p)
    stub = os.environ.get('PULSE_RELAY_FILE')
    if stub:
        loaded = json.load(open(stub))
        return [p for p in (loaded if isinstance(loaded, list) else [loaded]) if ok(p)]
    req = urllib.request.Request(POLL, headers={'User-Agent': 'pulse-pull-action'})
    with urllib.request.urlopen(req, timeout=30) as r:
        lines = r.read().decode('utf-8', 'replace').strip().split('\n')
    found = []
    for ln in lines:
        if not ln.strip():
            continue
        try:
            env = json.loads(ln)
        except Exception:
            continue
        t = env.get('time', 0)
        try:
            payload = json.loads(env.get('message', ''))
        except Exception:
            payload = None
        if payload is not None and ok(payload):
            found.append((t, payload))
        elif isinstance(env.get('attachment'), dict) and env['attachment'].get('url'):
            # ntfy silently converts >4KB bodies into attachments; recover them
            try:
                areq = urllib.request.Request(env['attachment']['url'], headers={'User-Agent': 'pulse-pull-action'})
                with urllib.request.urlopen(areq, timeout=30) as r:
                    payload = json.loads(r.read(65536).decode('utf-8', 'replace'))
            except Exception as e:
                print('skipping unreadable relay attachment (%s)' % e)
                continue
            if ok(payload):
                found.append((t, payload))
            else:
                print('skipping relay attachment with invalid payload (kind/date/sig)')
    found.sort(key=lambda x: x[0])
    return [p for _, p in found]


def assemble_editions(parts):
    """Join complete part sets into pulse-edition-v1 dicts, oldest edition first."""
    sets = {}
    for p in parts:
        sets.setdefault((p['edition_date'], str(p.get('h', '')), p['n']), {})[p['i']] = p['data']
    out = []
    for (date, h, n), chunks in sets.items():
        if len(chunks) != n:
            print('edition %s: %d of %d parts in window — ignored until complete' % (date, len(chunks), n))
            continue
        blob = ''.join(chunks[i] for i in range(1, n + 1))
        if h and hashlib.sha256(blob.encode()).hexdigest()[:16] != h:
            print('edition %s: checksum mismatch — ignored' % date)
            continue
        try:
            ed = json.loads(zlib.decompress(base64.b64decode(blob)).decode('utf-8'))
        except Exception as e:
            print('edition %s: undecodable (%s) — ignored' % (date, e))
            continue
        if isinstance(ed, dict) and ed.get('kind') == 'pulse-edition-v1' and isinstance(ed.get('days'), list):
            out.append(ed)
    out.sort(key=lambda e: str(e.get('edition_date', '')))
    return out


# ---------- markdown helpers (the edition files are a small fixed dialect) ----------
def md_html(md):
    """Edition markdown -> HTML for a feed description: headings, paragraphs, lists, links, bold."""
    out, in_list = [], False
    for ln in md.split('\n'):
        s = ln.strip()
        if not s or s.startswith('# ') or s == '---':
            continue
        t = _xesc(s)
        t = re.sub(r'\[([^\]]+)\]\((https?://[^)\s]+)\)', r'<a href="\2">\1</a>', t)
        t = re.sub(r'\*\*([^*]+)\*\*', r'<b>\1</b>', t)
        is_li = t.startswith('- ')
        if is_li and not in_list:
            out.append('<ul>')
        if not is_li and in_list:
            out.append('</ul>')
        in_list = is_li
        if is_li:
            out.append('<li>%s</li>' % t[2:])
        elif t.startswith('#'):
            out.append('<h4>%s</h4>' % t.lstrip('#').strip())
        else:
            out.append('<p>%s</p>' % t)
    if in_list:
        out.append('</ul>')
    return ''.join(out)


def brief_parts(md):
    """(quiet, also_noted_count, markdown without the full items) for one edition."""
    keep, skipping = [], False
    for ln in md.split('\n'):
        s = ln.strip()
        if s.startswith('### '):
            skipping = True          # a full item: already its own feed entry
            continue
        if skipping and (s == '---' or s.startswith('## ') or s.startswith('Unchanged:')):
            skipping = False
        if not skipping:
            keep.append(ln)
    rest = '\n'.join(keep)
    quiet = bool(re.search(r'^##\s+Quiet day', md, re.M))
    noted = len(re.findall(r'^- ', md.split('## Also noted', 1)[1], re.M)) if '## Also noted' in md else 0
    return quiet, noted, rest


def brief_xml(date, md):
    """The per-edition brief item, or None when the edition has only full items."""
    quiet, noted, rest = brief_parts(md)
    if not quiet and not noted:
        return None
    day = datetime.datetime.strptime(date, '%Y-%m-%d').strftime('%b %-d')
    if quiet:
        title = 'Pulse · %s · quiet day' % day + (' · %d also noted' % noted if noted else '')
    else:
        title = 'Pulse · %s · also noted (%d)' % (day, noted)
    desc = md_html(rest).replace(']]>', ']]&gt;')
    return ('<item><title>%s</title><link>%s</link><guid isPermaLink="false">pulse-%s-%d</guid>'
            '<pubDate>%s</pubDate><description><![CDATA[%s]]></description></item>'
            % (_xesc(title), SITE, date, BRIEF_IDX, _rfc822(date), desc))


def item_xml(date, idx, it):
    head = _txt(it.get('head'), 300) or 'Pulse item'
    link = _txt(it.get('link'), 1000)
    if not re.match(r'^https?://', link):
        link = SITE  # never emit relative/None/javascript: links
    tag = _txt(it.get('tag'), 10).upper()
    tag = tag if tag in ('ACT', 'WATCH') else ''
    module = _txt(it.get('module'), 10)
    if re.match(r'^Phase [0-7]$', module):
        mod = ' · ' + module
    elif len(module) == 1 and module.upper() in 'ABCDEFGHI':
        mod = ' · Module ' + module.upper()
    else:
        mod = ''
    desc = '<p>%s</p>' % _xesc(_txt(it.get('summary')))
    why = _txt(it.get('why'))
    if why:
        desc += '<p><b>Why it matters:</b> %s</p>' % _xesc(why)
    if tag:
        desc += '<p><i>%s%s</i></p>' % (tag, mod)
    return ('<item><title>%s</title><link>%s</link><guid isPermaLink="false">pulse-%s-%d</guid>'
            '<pubDate>%s</pubDate><description><![CDATA[%s]]></description></item>'
            % (_xesc(head), _xesc(link), date, idx, _rfc822(date), desc))


def existing_items():
    """Parse (guid_date, guid_idx, xml_block) triples for pulse items out of the current feed.xml."""
    if not os.path.exists(FEED_PATH):
        return []
    txt = open(FEED_PATH).read()
    out = []
    for block in re.findall(r'<item>.*?</item>', txt, re.S):
        gm = re.search(r'<guid[^>]*>pulse-(\d{4}-\d{2}-\d{2})-(\d+)</guid>', block)
        if gm:
            out.append((gm.group(1), int(gm.group(2)), block))
    return out


def load_json(path, default):
    if os.path.exists(path):
        try:
            return json.load(open(path))
        except Exception:
            pass
    return default


def apply_editions(editions):
    """Merge full editions into pulse.json (+ archive overflow). Returns the pulse dict."""
    pulse = load_json(PULSE_PATH, {'days': [], 'top3': {}})
    days = {d['date']: d['md'] for d in pulse.get('days', []) if DATE_RE.match(str(d.get('date', '')))}
    top3 = dict(pulse.get('top3') or {})
    for ed in editions:
        for d in ed.get('days') or []:
            date, md = str(d.get('date', '')), d.get('md')
            if DATE_RE.match(date) and isinstance(md, str) and md.strip():
                days[date] = _txt(md, 60000) + '\n'
        mo, t3 = str(ed.get('top3_month', '')), ed.get('top3')
        if re.match(r'^\d{4}-\d{2}$', mo) and isinstance(t3, str) and t3.strip():
            top3[mo] = _txt(t3, 30000) + '\n'
    order = sorted(days, reverse=True)
    keep, overflow = order[:KEEP_DAYS], order[KEEP_DAYS:]
    months = {d[:7] for d in keep}
    old_top3 = {m: t for m, t in top3.items() if m not in months}
    if overflow or old_top3:
        arch = load_json(ARCHIVE_PATH, {'days': [], 'top3': {}})
        adays = {d['date']: d['md'] for d in arch.get('days', [])}
        adays.update({d: days[d] for d in overflow})
        atop = dict(arch.get('top3') or {})
        atop.update(old_top3)
        write_atomic(ARCHIVE_PATH, json.dumps({'days': [{'date': d, 'md': adays[d]} for d in sorted(adays, reverse=True)],
                                               'top3': atop}, ensure_ascii=False) + '\n')
    pulse = {'updated': NOW, 'edition_date': keep[0] if keep else '',
             'days': [{'date': d, 'md': days[d]} for d in keep],
             'top3': {m: t for m, t in top3.items() if m in months}}
    write_atomic(PULSE_PATH, json.dumps(pulse, ensure_ascii=False) + '\n')
    return pulse


NOW = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
messages = poll_messages()  # raises on transport failure -> Action turns red, files untouched
payloads = [p for p in messages if p.get('kind') == 'pulse-relay-v1']
editions = sorted([p for p in messages if p.get('kind') == 'pulse-edition-v1']
                  + assemble_editions([p for p in messages if p.get('kind') == 'pulse-edition-part-v1']),
                  key=lambda e: str(e.get('edition_date', '')))

old_status = load_json(STATUS_PATH, {})

# Hand-off between the two places this script runs. The cloud run applies its relay-set.json
# locally (PULSE_RELAY_FILE) and pushes; it is only certain to commit pulse-status.json and
# feed.xml, so the full editions also ride in pulse-status.json under "pending". The Action,
# which runs on that push, folds "pending" into pulse.json and removes it. Whoever can push
# to this repo can edit pulse.json directly, so "pending" needs no signature.
LOCAL_APPLY = bool(os.environ.get('PULSE_RELAY_FILE'))
pending = old_status.pop('pending', None)
if isinstance(pending, list) and not LOCAL_APPLY:
    carried = [e for e in pending if isinstance(e, dict) and e.get('kind') == 'pulse-edition-v1'
               and DATE_RE.match(str(e.get('edition_date', ''))) and isinstance(e.get('days'), list)]
    editions = sorted(carried + editions, key=lambda e: str(e.get('edition_date', '')))
    if not payloads and not editions:      # nothing usable in it: just drop the key
        write_atomic(STATUS_PATH, json.dumps(old_status) + '\n')

if not payloads and not editions:
    # Poll worked but no fresh relay message. Stamp the check at most once per
    # UTC day so the poller doesn't commit an identical heartbeat every run.
    if str(old_status.get('checked_at', ''))[:10] == NOW[:10]:
        print('no relay payload in window · heartbeat already stamped today — no write')
        sys.exit(0)
    status = dict(old_status)
    status.update({'checked_at': NOW, 'source': 'relay-poll-empty'})
    status.setdefault('edition_date', '')
    write_atomic(STATUS_PATH, json.dumps(status) + '\n')
    print('no relay payload in window · status stamped %s (edition still %s)'
          % (NOW, status.get('edition_date') or 'unknown'))
    sys.exit(0)

old_pulse_raw = open(PULSE_PATH).read() if os.path.exists(PULSE_PATH) else ''
pulse = apply_editions(editions) if editions else load_json(PULSE_PATH, {'days': [], 'top3': {}})
if editions and old_pulse_raw:
    # an identical re-poll must not produce a commit: keep the old file when only "updated" moved
    try:
        o = json.loads(old_pulse_raw)
        if o.get('days') == pulse['days'] and o.get('top3') == pulse['top3']:
            write_atomic(PULSE_PATH, old_pulse_raw)
    except Exception:
        pass

items = existing_items()
for payload in payloads:  # oldest first, so a later relay for the same date wins
    date = payload['edition_date']
    items = [(date, i, item_xml(date, i, it)) for i, it in enumerate(payload.get('items') or [])] \
        + [(d, i, b) for d, i, b in items if d != date or i == BRIEF_IDX]

# per-edition brief items, regenerated from pulse.json so they always match the stored edition
brief_days = {d['date']: d['md'] for d in pulse.get('days', []) if d['date'] >= BRIEF_FROM}
items = [(d, i, b) for d, i, b in items if not (i == BRIEF_IDX and d in brief_days)]
for date, md in brief_days.items():
    b = brief_xml(date, md)
    if b:
        items.append((date, BRIEF_IDX, b))

items.sort(key=lambda x: (x[0], -x[1]), reverse=True)  # date descending, index ascending within a day
merged = [b for _, _, b in items[:MAX_ITEMS]]

# keep the job-watch items (guid jobs-...) that pull_jobs.py writes into the same feed,
# interleaved by date; pulse items sort ahead of job items on the same day
_jobs = re.findall(r'<item>(?:(?!</item>).)*?<guid[^>]*>jobs-\d{4}-\d{2}-\d{2}-\d+</guid>.*?</item>', open(FEED_PATH).read(), re.S) if os.path.exists(FEED_PATH) else []


def _order_all(block):
    gm = re.search(r'<guid[^>]*>(pulse|jobs)-(\d{4}-\d{2}-\d{2})-(\d+)</guid>', block)
    return (gm.group(2), 1 if gm.group(1) == 'pulse' else 0, -int(gm.group(3))) if gm else ('0000-00-00', 0, 0)


merged = sorted(merged + _jobs, key=_order_all, reverse=True)

feed = ('<?xml version="1.0" encoding="UTF-8"?>\n<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom"><channel>'
        '<title>The Pulse and Job Watch</title>'
        '<link>' + SITE + '</link>'
        '<atom:link href="' + SITE + 'feed.xml" rel="self" type="application/rss+xml"/>'
        '<description>The Pulse: 0–3 items a day a health-system clinical-AI leader would be embarrassed to miss, de-hyped by contract, plus one brief entry per edition (quiet-day note and also-noted list). Also carries the daily job watch (items titled New job / Job closed / Job reposted / Job update).</description>'
        '<language>en-us</language><ttl>180</ttl>' + ''.join(merged) + '</channel></rss>\n')

# the status line tracks the newest edition; a backfill of an older day never moves it backward
dated = [(p['edition_date'], bool(p.get('quiet')), len(p.get('items') or [])) for p in payloads]
for ed in editions:
    d = str(ed.get('edition_date', ''))
    if DATE_RE.match(d) and d not in [x[0] for x in dated]:
        md = next((x['md'] for x in pulse.get('days', []) if x['date'] == d), '')
        dated.append((d, bool(re.search(r'^##\s+Quiet day', md, re.M)), len(re.findall(r'^### ', md, re.M))))
newest_date = max(x[0] for x in dated)
newest = [x for x in dated if x[0] == newest_date][-1]
if newest[0] >= str(old_status.get('edition_date', '')):
    status = {'edition_date': newest[0], 'quiet': newest[1], 'items_today': newest[2],
              'checked_at': NOW, 'source': 'relay'}
    # an identical re-poll of the same edition must not produce a commit
    same = all(old_status.get(k) == status[k] for k in ('edition_date', 'quiet', 'items_today')) \
        and str(old_status.get('checked_at', ''))[:10] == NOW[:10]
    if same:
        status = old_status
else:
    status = dict(old_status)
    status.update({'checked_at': NOW, 'source': 'relay-backfill'})

if LOCAL_APPLY and editions:
    status = dict(status, pending=[{k: v for k, v in e.items() if k != 'sig'} for e in editions][-2:])

if not os.path.exists(FEED_PATH) or open(FEED_PATH).read() != feed:
    write_atomic(FEED_PATH, feed)
write_atomic(STATUS_PATH, json.dumps(status) + '\n')
print('feed.xml: %d bytes · %d items · merged %d item relay(s) [%s] and %d full edition(s) [%s] · status edition %s (quiet=%s)'
      % (len(feed), len(merged), len(payloads), ', '.join(p['edition_date'] for p in payloads),
         len(editions), ', '.join(str(e.get('edition_date')) for e in editions),
         status.get('edition_date'), status.get('quiet')))
