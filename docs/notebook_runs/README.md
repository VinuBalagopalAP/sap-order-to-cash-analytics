# Notebook runs

Notebooks exported from Databricks with their results, kept as evidence. To change or import code, use the `.py` files in [`databricks/`](../../databricks/README.md), not these copies.

## 31 Dec 2026, currency conversion (Epic 4)

| Export | Source | Result |
|---|---|---|
| [`04_1_decode_currency_rates`](2026-12-31_currency_conversion/04_1_decode_currency_rates.ipynb) | [`.py`](../../databricks/gold/04_1_decode_currency_rates.py) | 64 decimal rows, 11,901 rates, 0 missing rates |
| [`04_2_currency_conversion_utils`](2026-12-31_currency_conversion/04_2_currency_conversion_utils.ipynb) | [`.py`](../../databricks/gold/04_2_currency_conversion_utils.py) | All 7 test cases passed |
| [`04_3_convert_sd_amounts_usd`](2026-12-31_currency_conversion/04_3_convert_sd_amounts_usd.ipynb) | [`.py`](../../databricks/gold/04_3_convert_sd_amounts_usd.py) | 6 tables `OK`, 0 exceptions |

The code is the same as the `.py` files, except in `04_1`: the export defines `decode_sap_inverted_date` twice, with an earliest year of 1900 in step 1 and 1000 in step 2. Only step 2 uses it, so the result is the same. The `.py` file defines it once, with 1000.

Details are in [Databricks setup, section 8](../setup/databricks_setup.md#8-currency-conversion-epic-4).
