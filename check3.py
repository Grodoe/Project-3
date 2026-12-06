import re, sys, collections
import config

def parse(path):
    for line in open(path):
        ev = re.search(r'ev=(\w+)', line)
        if ev:
            yield ev.group(1), dict(re.findall(r'(\w+)=(-?\w+)', line))

send = list(parse('send.log'))
recv = list(parse('recv.log'))

# 1. rcvWin falls as the buffer fills
acks = [int(f['win']) for e, f in recv if e == 'SEND']
print("1. receiver-advertised rcvWin: min=%d max=%d distinct=%s (RCV_BUF=%d)"
      % (min(acks), max(acks), sorted(set(acks)), config.RCV_BUF))
print("   sender usable window seen:", sorted({int(f['win']) for e, f in send if e == 'RECV'}))

# 2. never more outstanding than the window, first transmissions only
seen, bad = set(), []
for e, f in send:
    if e == 'SEND' and int(f['len']) > 0:
        s = int(f['seq'])
        if s in seen:
            continue
        seen.add(s)
        out, win = int(f['next']) - int(f['base']), int(f['win'])
        probe = (win == 0 and out == 1)
        if out > win and not probe:
            bad.append((s, out, win))
print("2. first transmissions exceeding the window (probes excluded):", len(bad), bad[:5])
print("   probes sent:", sum(1 for e, f in send if e == 'SEND' and int(f['len']) > 0
      and int(f['win']) == 0 and int(f['next']) - int(f['base']) == 1))

# 4. exactly-once delivery (covers probes too)
d = [int(f['seq']) for e, f in recv if e == 'DELIVER']
dups = [k for k, v in collections.Counter(d).items() if v > 1]
print("4. delivered=%d duplicates=%s in-order=%s" % (len(d), dups, d == list(range(len(d)))))
print("   DROP events on receiver (full-buffer discards):", sum(1 for e, f in recv if e == 'DROP'))