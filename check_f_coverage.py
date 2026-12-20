#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""按里程碑检查 F 规则覆盖（规则见 `00 §4.2`）。

**声明方式（只认这两种，不猜散文）：**

    # F-COVERAGE: F1, F2, F3        ← 文件头，作用于该文件全部测试

    def test_xxx(self):
        \"\"\"F7\"\"\"                    ← docstring 首行，只写编号

其它写法（"F1–F14"、"M0 baseline: F1, F2"、句中提到 F13）**一律不计**。
理由见文件末尾的注释：宽松匹配会制造「假绿」，比漏报更危险。

用法：
    python check_f_coverage.py tests --milestone M0
    python check_f_coverage.py tests --selftest
"""
import os
import re
import sys
import glob
import ast

SCOPE = {
    'M0': {1, 2, 3, 9, 10, 12, 13},
    'M1': {4, 11},
    'M2': {5, 7},
    'M3': {6, 8, 14},
    'all': set(range(1, 15)),
}

MARKER_RE = re.compile(r'#\s*F-COVERAGE\s*:\s*(.+)')
ID_RE = re.compile(r'^F(\d{1,2})(?:\s*[,，]\s*F\d{1,2})*$', re.I)


def parse_ids(text):
    """从 'F1, F2' 这样的串里取编号；带区间或杂字的返回空集。"""
    t = text.strip().strip('*` ')
    ids = set()
    for part in re.split(r'[,，]', t):
        m = re.fullmatch(r'\s*F(\d{1,2})\s*', part, re.I)
        if not m:
            return set()          # 有任何一个片段不规整，整条作废
        ids.add(int(m.group(1)))
    return ids


def collect(path):
    src = open(path, encoding='utf-8').read()
    tree = ast.parse(src)
    base = os.path.basename(path)

    mod_ids = set()
    for line in src.split('\n'):
        m = MARKER_RE.search(line)
        if m:
            mod_ids |= parse_ids(m.group(1))

    rows = []

    def doc_first_line(node):
        doc = ast.get_docstring(node) or ''
        return doc.strip().split('\n')[0].strip() if doc.strip() else ''

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith('test'):
            ids = set()

            # 形式二：函数名前缀 test_f7_... / test_f4_f11_...
            m = re.match(r'^test((?:_f\d{1,2})+)', node.name, re.I)
            if m:
                ids |= {int(x) for x in re.findall(r'(\d{1,2})', m.group(1))}

            # 形式三：docstring 首行只写编号
            first = doc_first_line(node)
            if first and ID_RE.match(first):
                for part in re.split(r'[,，]', first):
                    mm = re.fullmatch(r'\s*F(\d{1,2})\s*', part, re.I)
                    if mm:
                        ids.add(int(mm.group(1)))

            rows.append((base, node.name, ids | mod_ids))
    return rows


def selftest():
    """检查器自己的回归：宽松匹配必须拒绝。"""
    import tempfile

    cases = [
        ('prose_range', '"""Database tests for F1–F14."""\nclass T:\n    def test_a(self):\n        pass\n', set()),
        ('prose_list', '"""M0 baseline: F1, F2, F3"""\nclass T:\n    def test_a(self):\n        pass\n', set()),
        ('marker', '# F-COVERAGE: F1, F2\nclass T:\n    def test_a(self):\n        pass\n', {1, 2}),
        ('docstring', 'class T:\n    def test_a(self):\n        """F7"""\n', {7}),
        ('docstring_multi', 'class T:\n    def test_a(self):\n        """F4, F11"""\n', {4, 11}),
        ('name_prefix', 'class T:\n    def test_f7_no_dropped(self):\n        pass\n', {7}),
        ('name_prefix_two', 'class T:\n    def test_f4_f11_branched(self):\n        pass\n', {4, 11}),
        ('name_not_f', 'class T:\n    def test_forbidden_scan(self):\n        pass\n', set()),
    ]
    bad = 0
    for name, src, want in cases:
        with tempfile.NamedTemporaryFile('w', suffix='.py', delete=False, encoding='utf-8') as f:
            f.write(src)
            p = f.name
        got = set()
        for _, _, ids in collect(p):
            got |= ids
        os.unlink(p)
        ok = got == want
        print(f'  {"OK  " if ok else "FAIL"} {name}: got={sorted(got)} want={sorted(want)}')
        if not ok:
            bad += 1
    print(f'\n自检：{len(cases) - bad}/{len(cases)} 通过')
    return 0 if bad == 0 else 1


def main():
    args = sys.argv[1:]
    if '--selftest' in args:
        return selftest()

    milestone = 'all'
    if '--milestone' in args:
        i = args.index('--milestone')
        milestone = args[i + 1]
        del args[i:i + 2]
    targets = args or ['tests']

    paths = []
    for t in targets:
        if os.path.isdir(t):
            paths += sorted(glob.glob(os.path.join(t, 'test_*.py')))
        elif os.path.isfile(t):
            paths.append(t)
        else:
            print(f'跳过（不存在）：{t}')
    if not paths:
        print('没找到任何 test_*.py')
        return 1

    rows = []
    for p in paths:
        rows += collect(p)

    covered = set()
    for _, _, ids in rows:
        covered |= ids

    required = SCOPE[milestone]
    missing = sorted(required - covered)

    print(f'范围：{milestone}（{len(required)} 条 F）')
    print(f'扫描：{len(paths)} 个文件，{len(rows)} 个测试')
    print()
    for f, name, ids in rows:
        mark = ','.join(f'F{i}' for i in sorted(ids)) or '未声明'
        print(f'  {f:26s} {name:52s} {mark}')

    print()
    if missing:
        print(f'本里程碑未覆盖（{len(missing)} 条）：{" ".join(f"F{i}" for i in missing)}')
        print('声明方式只能是两种：文件头 `# F-COVERAGE: F1, F2`，或 docstring 首行只写编号。')
        return 1

    print(f'{milestone} 要求的 {len(required)} 条 F 全部有测试声明')
    return 0


if __name__ == '__main__':
    sys.exit(main())

# 为什么只认显式标记：上一版允许从 docstring 里宽松匹配（为了兼容 F13 写在类名里），
# 结果一个写着 "F1–F14" 的模块头把全部 14 条都标成已覆盖，制造了假绿。
# 假绿比漏报危险——漏报会被追查，假绿会让人以为已经测过。
