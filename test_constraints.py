#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""验证 F2 / F3 / F9 / F10 / F12 是「数据库层」而不是「注释层」。

做法：从 10-SCHEMA.md 里抽出全部 ```sql 块，在 :memory: 里建库，
再逐条尝试违反约束的写入，断言它们必须失败。

用法：python3 tests/test_constraints.py spec2/10-SCHEMA.md
"""
import re
import sys
import sqlite3

path = sys.argv[1] if len(sys.argv) > 1 else 'spec2/10-SCHEMA.md'
src = open(path, encoding='utf-8').read()

db = sqlite3.connect(':memory:')
db.execute('PRAGMA foreign_keys=ON')
for block in re.findall(r'```sql\n(.*?)```', src, re.S):
    for stmt in re.split(r';\s*\n', block):
        if stmt.strip():
            try:
                db.execute(stmt)
            except sqlite3.OperationalError as e:
                if 'already exists' not in str(e):
                    raise

failures = []


def must_fail(label, fn):
    try:
        fn()
    except sqlite3.DatabaseError as e:
        print(f'  OK {label}  [{type(e).__name__}]')
        return
    failures.append(label)
    print(f'  FAIL {label} —— 居然成功了')


def seed_event(eid='e1', kind='prompt', meta=None):
    db.execute(
        "INSERT INTO event_log(event_id,harness,session_id,turn,ts,role,kind,raw,raw_hash,meta)"
        " VALUES(?,?,?,?,?,?,?,?,?,?)",
        (eid, 'cc', 'cc:1', 1, '2026-12-01T00:00:00+08:00', 'user', kind, 'x', 'h', meta))


def seed_node(nid='n1', ev='e1'):
    db.execute(
        "INSERT INTO core_node(node_id,anchor_key,kind,title,gist,first_seen_ev,"
        "last_touch_ts,created_ts,updated_ts) VALUES(?,?,?,?,?,?,?,?,?)",
        (nid, 'ak-' + nid, 'thread', 't', 'g', ev, 't', 't', 't'))


print('F9 / F10 · satellite 的 CHECK 约束')
seed_event()
seed_node()
must_fail('ptr_events 为空数组被拒', lambda: db.execute(
    "INSERT INTO satellite(sat_id,anchor_id,span_start_ts,span_end_ts,summary,"
    "ptr_events,created_ts) VALUES('s1','n1','t','t','sum','[]','t')"))
must_fail('depth=3 被拒', lambda: db.execute(
    "INSERT INTO satellite(sat_id,anchor_id,span_start_ts,span_end_ts,summary,"
    "ptr_events,depth,created_ts) VALUES('s2','n1','t','t','sum','[\"e1\"]',3,'t')"))

print('F12 · 节点不得删除、不得复用 ID')
must_fail('DELETE core_node 被拒', lambda: db.execute("DELETE FROM core_node WHERE node_id='n1'"))
db.execute("INSERT INTO node_tombstone(node_id,retired_ts,reason) VALUES('n1','t','manual')")
seed_event('e2', 'message')
must_fail('复用已退役 node_id 被拒', lambda: seed_node('n1', 'e2'))

print('F2 / F3 · 不可变')
must_fail('UPDATE event_log 被拒', lambda: db.execute("UPDATE event_log SET raw='y' WHERE event_id='e1'"))

# BEFORE DELETE 是**行级**触发器：表为空时不触发。
# 所以必须先插一行再删，否则这个断言会「通过」——但它通过的理由是「没东西可删」。
db.execute("INSERT INTO claim(claim_id,subject,predicate,slot,object,src_ev,valid_from,created_ts)"
           " VALUES('c1','repo','default_branch','branch','main','e1','t','t')")
must_fail('DELETE claim 被拒', lambda: db.execute("DELETE FROM claim WHERE claim_id='c1'"))
assert db.execute("SELECT count(*) FROM claim").fetchone()[0] == 1, 'claim 行被删掉了'

print('墓碑遮蔽 · visible_event')
seed_event('e3', 'tombstone', '{"target_event_id":"e3"}')
if db.execute("SELECT count(*) FROM visible_event WHERE event_id='e3'").fetchone()[0] == 0:
    print('  OK 被墓碑指向的事件不出现在 visible_event')
else:
    failures.append('墓碑过滤失效')
    print('  FAIL 被墓碑指向的事件仍可见')

print()
if failures:
    print(f'失败 {len(failures)} 项：{failures}')
    sys.exit(1)
print('全部通过：F2 / F3 / F9 / F10 / F12 与墓碑过滤均由数据库层保证')
