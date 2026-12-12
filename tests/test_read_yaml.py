import pytest

from urlib.read_yaml.read_yaml import ReadYaml

CUSTOMERS = """
bronze: dev.bronze.customers
silver: dev.silver.customers
scd_type2: true
columns:
  - {source: CustomerID, target: customer_id, primary_key: true}
  - {source: Region, target: region, primary_key: true}
  - {source: Name, target: name}
  - {source: City, target: city, primary_key: false}
"""


@pytest.fixture
def write_config(tmp_path):
    def write(text, name="customers"):
        (tmp_path / f"{name}.yaml").write_text(text)
        return ReadYaml(name, config_dir=tmp_path)

    return write


def test_fetch_table_name_returns_the_table_of_the_layer(write_config):
    config = write_config(CUSTOMERS)
    assert config.fetch_table_name("bronze") == "dev.bronze.customers"
    assert config.fetch_table_name("silver") == "dev.silver.customers"


def test_fetch_table_name_is_none_for_unknown_layer(write_config):
    assert write_config(CUSTOMERS).fetch_table_name("gold") is None


def test_columns_are_split_into_primary_and_non_primary_keys(write_config):
    config = write_config(CUSTOMERS)
    assert config.primary_keys == ["customer_id", "region"]
    assert config.non_primary_keys == ["name", "city"]


def test_keys_are_empty_when_config_has_no_columns(write_config):
    config = write_config("silver: dev.silver.customers")
    assert config.primary_keys == []
    assert config.non_primary_keys == []


def test_is_scd_reads_the_flag(write_config):
    assert write_config(CUSTOMERS).is_scd is True


def test_is_scd_defaults_to_false(write_config):
    assert write_config("silver: dev.silver.customers").is_scd is False


def test_missing_config_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        ReadYaml("missing", config_dir=tmp_path).read_yaml
