from datetime import datetime
from unittest.mock import Mock, call

import pandas as pd
import pytest

from dbhydra.src.mysql_db import MysqlDb
from dbhydra.src.tables import MysqlTable


@pytest.fixture
def db():
    database = MysqlDb(db_details={
        "LOCALLY": "True", "DB_SERVER": "", "DB_USERNAME": "",
        "DB_DATABASE": "", "DB_PASSWORD": "",
    })
    database.connection = Mock()
    database.cursor = Mock()
    return database


def test_dataframe_preserves_apostrophes_and_column_order(db):
    table = MysqlTable(db, "items", ["id", "title", "long text", "label", "url"],
                       ["int", "nvarchar(40)", "longtext", "char(12)", "varchar(255)"])
    frame = pd.DataFrame({
        "url": ["a'b?discount=10%"], "title": ["L'Oreal"],
        "label": ["O'Neil"], "long text": ["we're here\n你好"],
    })
    table.insert_from_df(frame)
    db.cursor.execute.assert_called_once_with(
        "INSERT INTO `items` (`title`, `long text`, `label`, `url`) VALUES (%s, %s, %s, %s)",
        ("L'Oreal", "we're here\n你好", "O'Neil", "a'b?discount=10%"),
    )
    db.connection.commit.assert_called_once_with()
    assert db.last_table_inserted_into == "items"


def test_insert_batches_leave_rows_unchanged(db):
    table = MysqlTable(db, "items", ["id", "name", "value"], ["int", "text", "int"])
    rows = [["O'Neil", 1], ["one\\two", None], ["a''b", "NULL"]]
    original = [list(row) for row in rows]
    db.cursor.execute.side_effect = [2, 1]
    assert table.insert(rows, batch=2) == [2, 1]
    sql = "INSERT INTO `items` (`name`, `value`) VALUES "
    assert db.cursor.execute.call_args_list == [
        call(sql + "(%s, %s), (%s, %s)", ("O'Neil", 1, "one\\two", None)),
        call(sql + "(%s, %s)", ("a''b", None)),
    ]
    assert db.connection.commit.call_count == 2
    assert rows == original


def test_explicit_id_binary_datetime_and_last_json_field(db):
    table = MysqlTable(db, "data", ["id", "raw", "stamp", "details"],
                       ["int", "blob", "datetime", "json"])
    row = (9, b"\x00'\xff", datetime(2024, 2, 29), '{"name":"O\'Neil"}')
    table.insert([row], insert_id=True, replace_apostrophes=False)
    db.cursor.execute.assert_called_once_with(
        "INSERT INTO `data` (`id`, `raw`, `stamp`, `details`) VALUES (%s, %s, %s, %s)",
        row,
    )


def test_try_mode_continues_after_failed_batch(db):
    table = MysqlTable(db, "items", ["id", "name"], ["int", "text"])
    db.cursor.execute.side_effect = [ValueError("example failure"), 1]
    table.insert([["first"], ["next's"]], try_mode=True)
    assert db.cursor.execute.call_count == 2
    db.connection.commit.assert_called_once_with()
    assert db.cursor.execute.call_args.args[1] == ("next's",)


def test_execute_keeps_positional_autocommit(db):
    db.execute("SELECT 1", False)
    db.cursor.execute.assert_called_once_with("SELECT 1")
    db.execute("SELECT %s", False, params=("it's",))
    db.cursor.execute.assert_called_with("SELECT %s", ("it's",))
    db.connection.commit.assert_not_called()


def test_partial_row_and_quoted_identifiers(db):
    table = MysqlTable(db, "a%b", ["id", "a`b", "extra"], ["int", "text", "int"])
    db.cursor.execute.return_value = 1
    assert table.insert([["it's 10%"]]) == 1
    db.cursor.execute.assert_called_once_with(
        "INSERT INTO `a%%b` (`a``b`) VALUES (%s)", ("it's 10%",),
    )


def test_mismatched_rows_are_rejected_before_batch_is_sent(db):
    table = MysqlTable(db, "items", ["id", "name", "n"], ["int", "text", "int"])
    with pytest.raises(ValueError, match="insert columns"):
        table.insert([["first", 42], ["next"]], batch=2)
    db.cursor.execute.assert_not_called()
