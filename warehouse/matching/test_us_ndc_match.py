import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from matching.engine import RxNormMatcher
from matching.pipeline import _ndc_matches


def test_ndc_package_links_to_rxnorm_id(tmp_path):
    rxnorm_file = tmp_path / "rxnorm_ndc.parquet"
    package_file = tmp_path / "ndc_package.parquet"

    pq.write_table(
        pa.table({
            "RXCUI": ["RX123"],
            "ATN": ["NDC"],
            "SAB": ["RXNORM"],
            "ATV": ["01234567890"],
        }),
        rxnorm_file,
    )

    pq.write_table(
        pa.table({
            "productndc": ["01234-5678"],
            "ndcpackagecode": ["01234-5678-90"],
            "packagedescription": ["Test package"],
        }),
        package_file,
    )

    connection = duckdb.connect(":memory:")
    try:
        matches = _ndc_matches(
            connection,
            {
                "rxnorm_ndc": rxnorm_file,
                "ndc_package": package_file,
            },
            RxNormMatcher([]),
        )
    finally:
        connection.close()

    assert matches["012345678"] == {"RX123"}