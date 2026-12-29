"""
CLI for the `pycldf` pockage.
"""
import contextlib
import csv
import logging
import sys
from collections.abc import Sequence

from clldutils.clilib import (
    ParserError,
    add_csv_field_size_limit,
    get_parser_and_subparsers,
    register_subcommands,
)
from clldutils.loglib import Logging
from termcolor import colored

import pycldf.commands


def main(
        args: Sequence[str] | None = None,
        catch_all: bool = False,
        parsed_args: list | None = None,
        log: logging.Logger | None = None,
) -> int | None:
    """
    Implements the main command, dispatches to subcommands.
    """
    parser, subparsers = get_parser_and_subparsers('cldf')
    add_csv_field_size_limit(parser, default=csv.field_size_limit())
    register_subcommands(subparsers, pycldf.commands)

    args = parsed_args or parser.parse_args(args=args)

    if not hasattr(args, "main"):
        parser.print_help()
        return 1

    with contextlib.ExitStack() as stack:
        if not log:  # pragma: no cover
            stack.enter_context(Logging(args.log, level=args.log_level))
        else:
            args.log = log
        try:
            return args.main(args) or 0
        except KeyboardInterrupt:  # pragma: no cover
            return 0
        except ParserError as e:
            print(colored(str(e), 'red'))
            return main([args._command, '-h'])  # pylint: disable=protected-access
        except Exception as e:  # pragma: no cover
            if catch_all:
                print(e)
                return 1
            raise


if __name__ == '__main__':  # pragma: no cover
    sys.exit(main() or 0)
