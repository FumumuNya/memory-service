#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""spec2 自检。用法：python3 check_spec.py spec2/
退出码 0 = 干净，1 = 有 ERROR。
"""
import os
import re
import sys
import glob
import sqlite3

SPEC = sys.argv[1] if len(sys.argv) > 1 else 'spec2'
paths = [p for p in sorted(glob.glob(os.path.join(SPEC, '*.md')))
         if not os.path.basename(p).startswith(('README', 'CHANGELOG'))]
docs = {os.path.basename(p): open(p, encoding='utf-8').read() for p in paths}
errors, warns = [], []

SEC_RE = re.compile(r'^#{2,3} (\d+(?:\.\d+)*)[\s　]', re.M)
REF_RE = re.compile(r'(\d{2})\s*§\s*(\d+(?:\.\d+)*)')
BARE_RE = re.compile(r'(?<![\d$本册])\s§\s*\d')
LOCAL_RE = re.compile(r'本册\s*§\s*(\d+(?:\.\d+)*)')

# ---------- 1 节号索引 ----------
sections = {}
for name, body in docs.items():
    nums = SEC_RE.findall(body)
    sections[name] = set(nums)
    if len(nums) != len(set(nums)):
        dup = [n for n in set(nums) if nums.count(n) > 1]
        errors.append(f'{name}: 节号重复 {sorted(dup)}')
    # 节号连续性：只查纯 x 与 x.y 的一级跳号
    tops = sorted({int(n) for n in nums if '.' not in n})
    if tops:
        gap = [i for i in range(1, max(tops) + 1) if i not in tops]
        if gap:
            warns.append(f'{name}: 缺一级节号 {gap}')

print(f'文档：{len(docs)} 份')
print('节数：' + ', '.join(f'{k.split("-")[0]}={len(v)}' for k, v in sorted(sections.items())))

# ---------- 2 跨册引用 ----------
file_by_prefix = {n.split('-')[0]: n for n in docs}
bare = 0
for name, body in docs.items():
    for pre, sec in REF_RE.findall(body):
        target = file_by_prefix.get(pre)
        if not target:
            errors.append(f'{name}: 引用了不存在的册 {pre} §{sec}')
        elif sec not in sections[target]:
            errors.append(f'{name}: 引用了 {pre} §{sec}，但 {target} 里没有这一节')
    for sec in LOCAL_RE.findall(body):
        if sec not in sections[name]:
            errors.append(f'{name}: 写了「本册 §{sec}」，但本册没有这一节')
    bare += len(BARE_RE.findall(body))
if bare:
    warns.append(f'有 {bare} 处 § 引用没有带册号前缀（应写成 40 §4.3）')

# ---------- 3 F 规则 ----------
alltext = '\n'.join(docs.values())
f_rows = re.findall(r'^\|\s*(F\d+)\s*\|', alltext, re.M)
f_max = max((int(x[1:]) for x in f_rows), default=0)
if len(set(f_rows)) != f_max:
    errors.append(f'F 规则行数 {len(f_rows)} ≠ 最大编号 F{f_max}')
for m in re.finditer(r'F1[–-]F(\d+)', alltext):
    if int(m.group(1)) != f_max:
        errors.append(f'文中写 F1–F{m.group(1)}，实际 F{f_max}')
print(f'F 规则：{len(set(f_rows))} 条（表中行数 {len(f_rows)}，含语言等价表的重复引用）')

# ---------- 4 表定义 ----------
tables = set(re.findall(r'CREATE TABLE (\w+)', alltext))
for m in re.finditer(r'`([a-z][a-z0-9_]{2,})`\s*表', alltext):
    if m.group(1) not in tables:
        errors.append(f'提到 `{m.group(1)}` 表，但没有 CREATE TABLE')
print(f'表：{len(tables)} 个')

# ---------- 5 DDL 可执行 ----------
blocks = re.findall(r'```sql\n(.*?)```', alltext, re.S)
db = sqlite3.connect(':memory:')
db.execute('PRAGMA foreign_keys=ON')
for b in blocks:
    for stmt in re.split(r';\s*\n', b):
        if not stmt.strip():
            continue
        try:
            db.execute(stmt)
        except Exception as e:
            if 'already exists' in str(e):
                continue
            errors.append(f'DDL 失败：{e}｜{stmt.strip()[:60]}')
tb = len([r for r in db.execute("select name from sqlite_master where type='table' and name<>'sqlite_sequence'")])
vw = len([r for r in db.execute("select name from sqlite_master where type='view'")])
tg = len([r for r in db.execute("select name from sqlite_master where type='trigger'")])
print(f'SQL 块：{len(blocks)} 个 → {tb} 张表、{vw} 个视图、{tg} 个触发器')

# ---------- 6 围栏 ----------
for name, body in docs.items():
    if body.count('```') % 2:
        errors.append(f'{name}: 代码围栏不配平')

# ---------- 7 变更追溯 ----------
changelog = os.path.join(SPEC, 'CHANGES.md')
if not os.path.exists(changelog):
    errors.append('缺少 CHANGES.md —— 改动无法回溯')
else:
    cl_mtime = os.path.getmtime(changelog)
    stale = [n for n, _ in docs.items() if os.path.getmtime(os.path.join(SPEC, n)) > cl_mtime + 1]
    if stale:
        warns.append(f'{len(stale)} 份册晚于 CHANGES.md，可能漏记一笔：{sorted(stale)}')

# ---------- 8 废弃用语 ----------
for bad, hint in [('三项机器判定', '判据 A 是四项'),
                  ('全局章节号', None)]:
    if bad in alltext and hint:
        errors.append(f'出现过时表述「{bad}」：{hint}')

print()
for w in warns:
    print('WARN  ' + w)
for e in errors:
    print('ERROR ' + e)
print(f'\n结果：{len(errors)} 错误，{len(warns)} 警告')
sys.exit(1 if errors else 0)
