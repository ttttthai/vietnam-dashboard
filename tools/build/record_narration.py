#!/usr/bin/env python3
"""Pre-record the Vietnamese film narration with a neural voice (Microsoft vi-VN-HoaiMyNeural via edge-tts).

Run with the git-ignored venv that has edge-tts:
    raw/voice/venv/bin/python tools/build/record_narration.py            # record new/changed lines only
    raw/voice/venv/bin/python tools/build/record_narration.py --dry-run  # list what would be recorded

How it works (voice skill: one sentence per clip, trimmed silence, the page adds 0.35 s gaps):
- each scene's `vi` text in data/narration.json is split into sentences exactly like mvSpeak() in
  vietnam_dashboard.html: /(?<=[.!?;…])\\s+/;
- each sentence gets a spoken form (spoken()), recorded once; the file name is a hash of
  spoken text + voice + rate, so unchanged lines are never re-recorded (resume-safe);
- clips go to audio/vi/<hash>.mp3 (mono, 40 kbps, leading/trailing silence trimmed);
- audio/vi/manifest.json maps each display sentence to its clip; clips no longer used are deleted;
- progress is logged to raw/voice/record.log.
The public narration text is sent to Microsoft's online TTS service (approved by the owner, 2026-12-02).
"""
import argparse, asyncio, hashlib, json, re, subprocess, sys, tempfile, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NARR = ROOT / 'data' / 'narration.json'
OUT = ROOT / 'audio' / 'vi'
LOG = ROOT / 'raw' / 'voice' / 'record.log'
VOICE, RATE = 'vi-VN-HoaiMyNeural', '-5%'
SPLIT = re.compile(r'(?<=[.!?;…])\s+')

# words the voice would misread; Vietnamese numbers (9,01% / 25.676) are left to the neural voice
ABBR = [
    (r'\bVN-Index\b', 'VN Index'), (r'\bUSD\b', 'đô la Mỹ'), (r'\bUPCoM\b', 'Úp côm'),
    (r'\bGDP\b', 'G D P'), (r'\bGRDP\b', 'G R D P'), (r'\bIMF\b', 'I M F'), (r'\bFDI\b', 'F D I'),
    (r'\bCPI\b', 'C P I'), (r'\bADB\b', 'A D B'), (r'\bAMRO\b', 'Am rô'), (r'\bAPEC\b', 'A pếch'),
    (r'\bVEF\b', 'V E F'), (r'\bEU\b', 'E U'), (r'\bSJC\b', 'S J C'), (r'\bHOSE\b', 'Hô se'),
    (r'\bHNX\b', 'H N X'), (r'\bFTSE\b', 'Phút-xi'), (r'\bSCB\b', 'S C B'), (r'\bVIC\b', 'V I C'),
    (r'\bVHM\b', 'V H M'), (r'\bIII\b', 'ba'),
]


def spoken(t):
    t = re.sub(r'≈\s*', 'khoảng ', t)
    t = re.sub(r'≥\s*', 'từ ', t)
    t = re.sub(r'>\s*(?=\d)', 'hơn ', t)
    t = re.sub(r'[“”"]', '', t)
    t = re.sub(r'(\d)\s*[–-]\s*(\d)', r'\1 đến \2', t)
    t = re.sub(r'\bQ([1-4])\b', r'quý \1', t)
    t = t.replace('×', ' lần ')
    for a, b in ABBR:
        t = re.sub(a, b, t)
    return re.sub(r'\s{2,}', ' ', t).strip()


def sentences():
    films = json.loads(NARR.read_text())['NARRATION']['films']
    seen = []
    for f in films.values():
        for s in f.get('scenes', []):
            for p in SPLIT.split(s.get('vi') or ''):
                p = p.strip()
                if p and p not in seen:
                    seen.append(p)
    return seen


def key(sp):
    return hashlib.sha1(f'{VOICE}|{RATE}|{sp}'.encode()).hexdigest()[:16]


def log(msg):
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with LOG.open('a') as fh:
        fh.write(time.strftime('%Y-%m-%d %H:%M:%S ') + msg + '\n')
    print(msg, flush=True)


async def record(sp, dst):
    import edge_tts
    with tempfile.TemporaryDirectory() as td:
        raw = Path(td) / 'raw.mp3'
        # the free service drops roughly a third of requests ("closed the connection before sending any audio");
        # short waits and many tries get every clip through
        for attempt in range(20):
            try:
                await edge_tts.Communicate(sp, VOICE, rate=RATE).save(str(raw))
                if raw.stat().st_size > 1000:
                    break
            except Exception as e:
                if attempt == 19:
                    raise
                if attempt and attempt % 5 == 0:
                    log(f'  still retrying ({attempt}): {str(e)[:80]}')
            await asyncio.sleep(1 + min(attempt, 8) * 0.5)
        trim = ('silenceremove=start_periods=1:start_threshold=-50dB:start_silence=0.03,'
                'areverse,silenceremove=start_periods=1:start_threshold=-50dB:start_silence=0.05,areverse')
        tmp = dst.with_suffix('.part.mp3')
        subprocess.run(['ffmpeg', '-loglevel', 'error', '-y', '-i', str(raw), '-af', trim, '-ac', '1',
                        '-ar', '24000', '-b:a', '40k', str(tmp)], check=True)
        tmp.rename(dst)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true')
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    S = sentences()
    man, todo = {}, []
    for d in S:
        sp = spoken(d)
        fn = key(sp) + '.mp3'
        man[d] = fn
        if not (OUT / fn).exists():
            todo.append((d, sp, fn))
    log(f'{len(S)} sentences, {len(todo)} to record ({VOICE} {RATE})')
    if a.dry_run:
        for d, sp, fn in todo:
            print(fn, '|', sp)
        return
    def write_manifest():   # only clips that exist, so a partial run is already usable by the page
        have = {d: fn for d, fn in man.items() if (OUT / fn).exists()}
        (OUT / 'manifest.json').write_text(json.dumps({'voice': VOICE, 'rate': RATE, 'clips': have}, ensure_ascii=False, indent=0))
        return len(have)

    sem, done = asyncio.Semaphore(3), [0]   # three requests at a time

    async def one(d, sp, fn):
        async with sem:
            try:
                await record(sp, OUT / fn)
            except Exception as e:
                log(f'FAILED {fn} {sp[:60]}: {str(e)[:80]}')
                return
            done[0] += 1
            log(f'[{done[0]}/{len(todo)}] {fn} {sp[:70]}')
            if done[0] % 10 == 0:
                write_manifest()

    await asyncio.gather(*(one(*t) for t in todo))
    used = set(man.values())
    for f in OUT.glob('*.mp3'):
        if f.name not in used:
            f.unlink()
            log(f'removed orphan {f.name}')
    n = write_manifest()
    log(f'manifest: {n}/{len(man)} clips' + ('' if n == len(man) else ' (run again for the rest)'))


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
