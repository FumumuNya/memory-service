#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""统一跑检查，不依赖 pytest。

用法：
    python run_checks.py                            # 自动找 tests/ 下所有 test_*.py
    python run_checks.py tests/                     # 指定目录
    python run_checks.py tests/test_forbidden.py    # 指定文件

两种测试写法都支持：
  1) 独立脚本：有顶层执行代码 / __main__ 段 → 子进程跑，看退出码
  2) pytest 风格：只定义了 test_* 函数        → 逐个调用，捕获异常

判定用 AST 静态分析，**不执行文件**——否则一个顶层就有副作用的脚本
会在判定阶段就把解释器带走（作者踩过）。
"""
import ast
import os
import sys
import glob
import importlib.util
import subprocess
import traceback


def top_level_test_funcs(path):
    """静态找出模块顶层的 test_* 函数名，不执行任何代码。"""
    try:
        tree = ast.parse(open(path, encoding='utf-8').read())
    except SyntaxError as e:
        return None, f'语法错误：{e}'
    return [n.name for n in tree.body
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
            and n.name.startswith('test_')], None


def run_as_script(path):
    r = subprocess.run([sys.executable, path], capture_output=True, text=True)
    out = ((r.stdout or '') + (r.stderr or '')).strip()
    if r.returncode not in (0,):
        out += f'\n（退出码 {r.returncode}）'
    return r.returncode == 0, out


def run_as_functions(path, names):
    spec = importlib.util.spec_from_file_location('_check_module', path)
    mod = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(mod)
    except SystemExit as e:
        return False, f'导入时触发 SystemExit({e.code})——这个文件应当按脚本跑'
    except Exception:
        return False, '导入失败：\n' + traceback.format_exc(limit=3)

    lines, failed = [], 0
    for name in names:
        fn = getattr(mod, name, None)
        if fn is None:
            continue
        try:
            fn()
            lines.append(f'  PASS  {name}')
        except Exception as e:
            failed += 1
            lines.append(f'  FAIL  {name}: {type(e).__name__}: {e}')
            tb = traceback.format_exc(limit=2).rstrip().replace('\n', '\n        ')
            lines.append('        ' + tb)
    return failed == 0, '\n'.join(lines)


def main():
    targets = sys.argv[1:] or ['tests']
    files = []
    for t in targets:
        if os.path.isdir(t):
            files += sorted(glob.glob(os.path.join(t, 'test_*.py')))
        elif os.path.isfile(t):
            files.append(t)
        else:
            print(f'跳过（不存在）：{t}')
    if not files:
        print('没找到任何 test_*.py')
        return 1

    results = []
    for f in files:
        names, err = top_level_test_funcs(f)
        if err:
            print(f'\n=== {f} ===\n{err}')
            results.append((f, False, 'syntax'))
            continue
        mode = 'functions' if names else 'script'
        print(f'\n=== {f}  [{mode}] ===')
        if names:
            ok, out = run_as_functions(f, names)
        else:
            ok, out = run_as_script(f)
        print(out)
        results.append((f, ok, mode))

    print('\n' + '=' * 52)
    for f, ok, mode in results:
        print(f'{"PASS" if ok else "FAIL"}  {f}  [{mode}]')
    bad = sum(1 for _, ok, _ in results if not ok)
    print(f'\n{len(results) - bad}/{len(results)} 通过')
    return 0 if bad == 0 else 1


if __name__ == '__main__':
    sys.exit(main())
