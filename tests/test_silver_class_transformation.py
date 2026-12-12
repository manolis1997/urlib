import pytest


@pytest.fixture
def transform(local_session):
    from urlib.silver_class_transformation import SilverTransformation

    source = local_session.createDataFrame(
        [(1, " Ann ", "x"), (2, None, "y")], "ID INT, Name STRING, Unused STRING"
    )

    def run(columns):
        return SilverTransformation(source, "customers", {"columns": columns}).apply_transformations()

    return run


def test_columns_are_renamed_and_unlisted_columns_dropped(transform):
    result = transform([{"source": "Name", "target": "name"}, {"source": "ID", "target": "id"}])
    assert result.columns == ["name", "id"]
    assert {tuple(row) for row in result.collect()} == {(" Ann ", 1), (None, 2)}


def test_transformation_expression_is_applied(transform):
    result = transform(
        [
            {"source": "ID", "target": "id"},
            {"source": "Name", "target": "name", "transformation": "upper(trim(Name))"},
        ]
    )
    assert {tuple(row) for row in result.collect()} == {(1, "ANN"), (2, None)}


def test_unknown_source_column_raises(transform):
    from pyspark.errors import AnalysisException

    with pytest.raises(AnalysisException):
        transform([{"source": "nope", "target": "nope"}]).collect()
