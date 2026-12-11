#!/usr/bin/env python3
"""Entry point for the MySQL GTID failover validator."""

from mysql_gtid_failover_validator.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
