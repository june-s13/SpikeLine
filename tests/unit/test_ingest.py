import json
from pathlib import Path

import duckdb

from vct_pipeline.ingest import run_ingest

SCORES_HEADER = "Tournament,Stage,Match Type,Match Name,Team A,Team B,Team A Score,Team B Score,Match Result\n"


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _raw_with_scores(root: Path, body: str) -> Path:
    _write(root / "vct_2024" / "matches" / "scores.csv", SCORES_HEADER + body)
    return root


def _rows(con: duckdb.DuckDBPyConnection, sql: str) -> list[tuple]:
    return con.execute(sql).fetchall()


def test_ingest_writes_parquet_with_lineage_and_quoted_commas(tmp_path, make_settings) -> None:
    raw = _raw_with_scores(
        tmp_path / "raw",
        (
            'VCT,Playoffs,Final,"Sun, Moon vs NRG","Sun, Moon",NRG,3,2,"Sun, Moon won"\n'
            "VCT,Playoffs,Semi,A vs B,A,B,2,0,A won\n"
        ),
    )
    settings = make_settings(raw)
    results = run_ingest(settings, tables={"scores"})
    assert [r.status for r in results] == ["ingested"]
    assert results[0].rows == 2 and results[0].schema_version == "v1"

    con = duckdb.connect()
    rows = _rows(
        con,
        f"""select team_a, match_result, _season, _source_row_number, _source_file
                          from read_parquet('{results[0].output_path}') order by _source_row_number""",
    )
    assert rows[0][:4] == ("Sun, Moon", "Sun, Moon won", 2024, 1)
    assert rows[1][3] == 2
    assert rows[0][4] == "vct_2024/matches/scores.csv"
    # every value is kept as text in bronze
    types = {r[0]: r[1] for r in _rows(con, f"describe select * from read_parquet('{results[0].output_path}')")}
    assert types["team_a_score"] == "VARCHAR"


def test_ingest_is_incremental_by_content_hash(tmp_path, make_settings) -> None:
    raw = _raw_with_scores(tmp_path / "raw", "VCT,P,F,A vs B,A,B,2,0,A won\n")
    settings = make_settings(raw)
    assert run_ingest(settings, tables={"scores"})[0].status == "ingested"
    assert run_ingest(settings, tables={"scores"})[0].status == "skipped_unchanged"
    assert run_ingest(settings, tables={"scores"}, force=True)[0].status == "ingested"

    _raw_with_scores(raw, "VCT,P,F,A vs B,A,B,2,0,A won\nVCT,P,F,C vs D,C,D,0,2,D won\n")
    changed = run_ingest(settings, tables={"scores"})[0]
    assert changed.status == "ingested" and changed.rows == 2 and changed.previous_rows == 1


def test_schema_drift_fails_the_file_and_keeps_old_partition(tmp_path, make_settings) -> None:
    raw = _raw_with_scores(tmp_path / "raw", "VCT,P,F,A vs B,A,B,2,0,A won\n")
    settings = make_settings(raw)
    good = run_ingest(settings, tables={"scores"})[0]

    drifted = SCORES_HEADER.strip() + ",Region\nVCT,P,F,A vs B,A,B,2,0,A won,EMEA\n"
    _write(raw / "vct_2024" / "matches" / "scores.csv", drifted)
    result = run_ingest(settings, tables={"scores"})[0]
    assert result.status == "failed"
    assert "Schema drift" in result.error and "Region" in result.error
    assert Path(good.output_path).exists()  # last good data stays available


def test_malformed_rows_are_quarantined_or_fail_the_file(tmp_path, make_settings) -> None:
    good_rows = "".join(f"VCT,P,F,T{i} vs U,T{i},U,2,0,T{i} won\n" for i in range(2000))
    raw = _raw_with_scores(tmp_path / "raw", good_rows + "VCT,P,F,bad row with,too,many,columns,1,2,3,4\n")
    settings = make_settings(raw)
    result = run_ingest(settings, tables={"scores"})[0]
    assert result.status == "ingested"
    assert result.rows == 2000 and result.rejected_rows == 1
    quarantine = settings.quarantine_dir / "scores" / "season=2024" / "rejected_rows.jsonl"
    assert json.loads(quarantine.read_text().splitlines()[0])["actual_columns"] == 11

    # More than 0.1% bad rows fails the file.
    raw = _raw_with_scores(tmp_path / "raw2", "VCT,P,F,A vs B,A,B,2,0,A won\nbroken,row\n")
    failed = run_ingest(make_settings(raw, tmp_path / "lake2"), tables={"scores"})[0]
    assert failed.status == "failed" and "rejected" in failed.error


def test_missing_required_file_is_reported(tmp_path, make_settings) -> None:
    raw = _raw_with_scores(tmp_path / "raw", "VCT,P,F,A vs B,A,B,2,0,A won\n")
    results = run_ingest(make_settings(raw), tables={"scores", "overview"})
    by_table = {r.table: r.status for r in results}
    assert by_table == {"scores": "ingested", "overview": "missing"}


def test_manifest_records_latest_success(tmp_path, make_settings) -> None:
    raw = _raw_with_scores(tmp_path / "raw", "VCT,P,F,A vs B,A,B,2,0,A won\n")
    settings = make_settings(raw)
    run_ingest(settings, tables={"scores"})
    entry = json.loads((settings.meta_dir / "manifest" / "scores" / "2024.json").read_text())
    assert entry["rows"] == 1
    log_lines = (settings.meta_dir / "ingest_log.jsonl").read_text().splitlines()
    assert len(log_lines) == 1


def test_full_synthetic_dataset_ingests_cleanly(synthetic_raw, make_settings) -> None:
    results = run_ingest(make_settings(synthetic_raw))
    statuses = {r.status for r in results}
    assert statuses == {"ingested"}
    versions = {(r.table, r.season): r.schema_version for r in results}
    assert versions[("teams_picked_agents", 2022)] == "v1"
    assert versions[("teams_picked_agents", 2024)] == "v2"
    assert versions[("players_stats", 2024)] == "v3"
