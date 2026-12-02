{# Deterministic surrogate key (decision D4): BIGINT from a deterministic hash
   of the natural key. Same input -> same key across runs, no lookup-order
   issues. -1 is reserved for the Unknown member; dbt unique tests catch a
   collision. DuckDB hash() is stable for a fixed DuckDB version, so pin the
   dbt-duckdb/duckdb versions in requirements.txt.
   v2: keys come from md5_number_lower(...), mod 2^63-1. The original
   hash()-based key (mod 2^53-1) produced real collisions once dim_drug held
   3.1M distinct combos on the real M1 data (13 duplicate keys, e.g.
   LYRICA/IMBRUVIKA dose variants); widening the modulus showed DuckDB's
   hash() itself returns the same value for some of these similar long
   strings. md5 is uniform, so 63-bit keys from it are collision-safe at
   this scale. #}
{% macro surrogate_key(columns) -%}
(md5_number_lower(concat_ws('|',
{%- for c in columns %}
    coalesce(cast({{ c }} as varchar), '<NULL>'){{ "," if not loop.last }}
{%- endfor %}
)) % 9223372036854775807)::BIGINT
{%- endmacro %}
