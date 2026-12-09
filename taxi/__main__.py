from argparse import ArgumentParser
from pathlib import Path
from tempfile import TemporaryDirectory

from .common import ROOT, spark_session


def main():
    parser = ArgumentParser(description="NYC TLC Yellow Taxi analysis for 2024.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("download", "profile", "etl", "analyze", "plot", "benchmark", "smoke", "_bench-worker"):
        command = commands.add_parser(name)
        if name == "smoke":
            continue
        command.add_argument("--raw", type=Path, default=ROOT / "data" / "raw")
        command.add_argument("--months", choices=(1, 3, 6, 12), type=int, default=1)
        if name != "download":
            command.add_argument("--run", default="local")
        if name in ("benchmark", "_bench-worker"):
            command.add_argument("--repeats", type=int, default=3)
        if name == "benchmark":
            command.add_argument("--sizes", nargs="+", type=int, choices=(1, 3, 6, 12),
                                 default=[1, 3])
        if name == "_bench-worker":
            command.add_argument("--engine", choices=("pandas", "spark"), required=True)
            command.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "smoke":
        spark = spark_session()
        try:
            with TemporaryDirectory(prefix="spark-smoke-", dir=ROOT / ".spark") as temp:
                path = (Path(temp) / "sample").as_posix()
                spark.range(10).write.parquet(path)
                count = spark.read.parquet(path).count()
                if count != 10:
                    raise RuntimeError(f"Expected 10 smoke-test rows, found {count}.")
                print(f"Spark {spark.version}, {spark.sparkContext.master}: Parquet read/write verified.")
        finally:
            spark.stop()
        return

    raw = args.raw.resolve()
    if args.command == "download":
        from .source import download
        download(raw, args.months)
        return

    run_root = ROOT / "runs"
    if Path(args.run).name != args.run or args.run in ("", ".", ".."):
        parser.error("--run must be a single directory name.")
    run = run_root / args.run / f"{args.months:02d}-months"
    processed = ROOT / "data" / "processed" / args.run / f"{args.months:02d}-months"
    if args.command == "profile":
        from .profile import profile
        profile(raw, args.months, run / "source_audit.json")
    elif args.command == "plot":
        from .plots import plot
        plot(run / "tables", run / "figures")
    elif args.command in ("benchmark", "_bench-worker"):
        from .benchmark import benchmark, worker
        if args.repeats < 1:
            parser.error("--repeats must be at least 1.")
        if args.command == "benchmark":
            benchmark(raw, list(dict.fromkeys(args.sizes)), args.repeats, run.parent / "benchmark")
        else:
            worker(args.engine, raw, args.months, args.repeats, args.output)
    else:
        spark = spark_session()
        try:
            if args.command == "etl":
                from .etl import etl
                etl(spark, raw, args.months, processed, run / "etl_audit.json")
            else:
                from .analytics import analyze
                if not (run / "etl_audit.json").is_file():
                    raise FileNotFoundError("Run ETL successfully before analyzing this run.")
                analyze(spark, processed, run / "tables")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
