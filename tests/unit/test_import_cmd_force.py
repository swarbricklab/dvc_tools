"""Regression tests for `dt import --force`.

`import_cmd` copied the --force/--resume contradiction guard from `dt get`,
but `dt import` has no --resume option, so any `dt import --force` call
crashed with NameError before doing any work.
"""

from pathlib import Path
from unittest.mock import patch

from click.testing import CliRunner

from dt import import_data as import_mod
from dt.cli import cli


@patch.object(import_mod, 'import_data')
def test_import_force_runs_without_name_error(mock_import, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    mock_import.return_value = (Path('file.csv.dvc'), '/cache')

    result = CliRunner().invoke(cli, ['import', 'myrepo', 'data/file.csv', '--force'])

    assert result.exit_code == 0, result.output
    mock_import.assert_called_once()
    assert mock_import.call_args.kwargs['force'] is True


@patch.object(import_mod, 'import_from_csv')
def test_import_force_csv_mode_runs_without_name_error(mock_csv, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    csv_file = tmp_path / 'paths.csv'
    csv_file.write_text('path\ndata/file.csv\n')
    mock_csv.return_value = [('data/file.csv', True, 'imported')]

    result = CliRunner().invoke(
        cli, ['import', 'myrepo', '--csv', str(csv_file), '--force']
    )

    assert result.exit_code == 0, result.output
    mock_csv.assert_called_once()
