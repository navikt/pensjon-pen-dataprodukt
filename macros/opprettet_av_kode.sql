{% macro opprettet_av_kode(opprettet_av) %}
    case
        when regexp_like({{ opprettet_av }}, '^([A-Z])([0-9]{1,6})$') then 'SAKSBEH'
        when regexp_like({{ opprettet_av }}, '^[0-9]{11}$') then 'BRUKER'
        else 'SYSTEM'
    end
{% endmacro %}
