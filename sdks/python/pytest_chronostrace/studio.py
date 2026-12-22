"""Local regression suite runner and terminal/desktop viewers."""

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .check import check_cassettes


def compare(base: Path, candidate: Path, workers=1, **policy):
    """Pair relative paths across two trusted agent recording directories."""
    if not 1 <= workers <= 4:
        raise ValueError("Choose between one and four workers")
    if base.is_file() and candidate.is_file():
        pairs = [(base, candidate)]
    elif base.is_dir() and candidate.is_dir():
        def abort(exc):
            raise exc

        def scan(root):
            paths = set()
            for folder, dirs, files in os.walk(root, onerror=abort):
                if any((Path(folder) / name).is_symlink() for name in dirs):
                    raise ValueError("Linked directories are unsupported")
                for name in files:
                    if name.endswith(".ctrace"):
                        path = Path(folder) / name
                        if path.is_symlink() or not path.is_file():
                            raise ValueError("Suite entries must be regular files")
                        paths.add(path.relative_to(root))
            return paths

        left, right = scan(base), scan(candidate)
        if not left:
            raise ValueError("Empty baseline directory")
        pairs = [(base / p if p in left else None, candidate / p if p in right else None)
                 for p in sorted(left | right)]
    else:
        raise ValueError("Choose two recordings or two directories")

    def evaluate(pair):
        old, new = pair
        if old is None or new is None:
            return {"passed": False, "state": "added" if old is None else "missing"}
        report = check_cassettes(old, new, **policy)
        return {key: report[key] for key in (
            "passed", "blocked_steps", "over_total", "before_ms", "after_ms"
        )} | {"state": "compared", "steps": len(report["steps"])}

    with ThreadPoolExecutor(max_workers=workers) as pool:
        cases = list(pool.map(evaluate, pairs))
    return {"version": 1, "passed": all(case["passed"] for case in cases), "cases": cases}


def lines(report, failures=False):
    for index, case in enumerate(report["cases"], 1):
        if failures and case["passed"]:
            continue
        verdict = "PASS" if case["passed"] else "FAIL"
        detail = case["state"]
        if detail == "compared":
            detail = (f'{case["blocked_steps"]}/{case["steps"]} blocked   '
                      f'{case["before_ms"]} -> {case["after_ms"]} ms')
            if case["over_total"]:
                detail += "   total exceeded"
        yield f"{index:04}   {verdict}   {detail}"


def terminal(report):
    failed = False
    page = 0
    while True:
        rows = list(lines(report, failed))
        print(f"ChronosTrace | {len(rows)} cases | page {page + 1}")
        print("\n".join(rows[page * 15:page * 15 + 15]) or "No matching cases")
        try:
            key = input("[n]ext [p]revious [f]ilter failures [q]uit > ").strip().lower()
        except EOFError:
            return
        if key == "q":
            return
        if key == "f":
            failed, page = not failed, 0
        if key == "n" and (page + 1) * 15 < len(rows):
            page += 1
        if key == "p":
            page = max(0, page - 1)


def desktop(workers, policy):
    import tkinter as tk
    from tkinter import filedialog, ttk

    root = tk.Tk()
    root.title("ChronosTrace · Local regression suite")
    root.geometry("780x520")
    root.configure(bg="#0b1324")
    tk.Label(root, text="ChronosTrace   /   Regression suite", bg="#0b1324",
             fg="#f6f9ff", font=("TkDefaultFont", 18, "bold")).pack(anchor="w", padx=20, pady=20)
    paths = [tk.StringVar(), tk.StringVar()]
    for title, value in zip(("Baseline", "Candidate"), paths):
        row = ttk.Frame(root)
        row.pack(fill="x", padx=20, pady=3)
        ttk.Label(row, text=title, width=12).pack(side="left")
        ttk.Entry(row, textvariable=value).pack(side="left", fill="x", expand=True)
        ttk.Button(row, text="File", command=lambda v=value: v.set(
            filedialog.askopenfilename(filetypes=[("Cassette", "*.ctrace")]))).pack(side="left")
        ttk.Button(row, text="Folder", command=lambda v=value: v.set(
            filedialog.askdirectory())).pack(side="left")
    status = tk.StringVar(value="Select two files or two folders")
    output = tk.Listbox(root, bg="#101f38", fg="#f1f5ff", font="TkFixedFont")
    pool = ThreadPoolExecutor(max_workers=1)

    def poll(future):
        if not future.done():
            root.after(100, poll, future)
            return
        run.configure(state="normal")
        try:
            result = future.result()
        except Exception:
            status.set("Comparison failed. Check inputs and CLI installation.")
            return
        status.set("PASS" if result["passed"] else "FAIL")
        for line in lines(result):
            output.insert("end", line)

    def start():
        if not all(v.get() for v in paths):
            status.set("Both inputs are required")
            return
        output.delete(0, "end")
        status.set("Comparing locally…")
        run.configure(state="disabled")
        poll(pool.submit(compare, *(Path(v.get()) for v in paths), workers, **policy))

    run = tk.Button(root, text="Compare locally", command=start, bg="#1559e6", fg="white")
    run.pack(pady=10)
    tk.Label(root, textvariable=status, bg="#0b1324", fg="#bfd8ff").pack()
    output.pack(fill="both", expand=True, padx=20, pady=14)
    root.mainloop()
    pool.shutdown(wait=False, cancel_futures=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", type=Path)
    parser.add_argument("--view", choices=["json", "terminal", "desktop"], default="json")
    parser.add_argument("--workers", type=int, choices=range(1, 5), default=1)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--max-step-increase-ms", type=int)
    parser.add_argument("--max-total-increase-ms", type=int)
    args = parser.parse_args()
    policy = dict(strict=args.strict, max_step_increase_ms=args.max_step_increase_ms,
                  max_total_increase_ms=args.max_total_increase_ms)
    if args.view == "desktop":
        if args.paths:
            parser.error("Use the file picker in desktop mode")
        desktop(args.workers, policy)
        return 0
    if len(args.paths) != 2:
        parser.error("Specify baseline and candidate paths")
    report = compare(*args.paths, args.workers, **policy)
    if args.view == "terminal":
        terminal(report)
    else:
        print(json.dumps(report))
    return 0 if report["passed"] else 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"Comparison error ({type(exc).__name__}). Check CLI, view and inputs.", file=sys.stderr)
        sys.exit(1)
