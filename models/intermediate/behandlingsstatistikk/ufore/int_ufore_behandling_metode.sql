{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='kravhode_id',
    )
}}

with

ref_kravhode as (
    select
        kravhode_id,
        opprettet_av,
        dato_endret
    from {{ ref('int_ufore_behandling_grunnlag') }}
),

ref_kravlinje as (
    select
        kravhode_id,
        kravlinje_id
    from {{ ref('stg_t_kravlinje') }}
),

ref_kravlinje_s as (
    select
        kravlinje_s_id,
        kravlinje_id,
        opprettet_av,
        dato_endret
    from {{ ref('stg_t_kravlinje_s') }}
),

valgte_kravhoder as (
    select
        kh.kravhode_id,
        kh.opprettet_av,
        kh.dato_endret as kravhode_dato_endret
    from ref_kravhode kh
    {% if is_incremental() and not avstem_alle %}
        left join {{ this }} eksisterende
            on kh.kravhode_id = eksisterende.kravhode_id
        where
            eksisterende.kravhode_id is null
            or kh.dato_endret > eksisterende.kravhode_dato_endret
            or (
                kh.dato_endret is not null
                and eksisterende.kravhode_dato_endret is null
            )
    {% endif %}
),

valgte_kravlinjer as (
    select
        kl.kravhode_id,
        kl.kravlinje_id
    from ref_kravlinje kl
    inner join valgte_kravhoder kh
        on kl.kravhode_id = kh.kravhode_id
),

kravlinje_s_klassifisert as (
    select
        kl.kravhode_id,
        kl.kravlinje_id,
        kls.dato_endret,
        kls.kravlinje_s_id,
        {{ opprettet_av_kode('kls.opprettet_av') }} as opprettet_av_kode
    from valgte_kravlinjer kl
    left join ref_kravlinje_s kls
        on kl.kravlinje_id = kls.kravlinje_id
),

kravlinje_tellinger as (
    select
        kravhode_id,
        kravlinje_id,
        max(dato_endret) as siste_dato_endret,
        count(case when kravlinje_s_id is not null and opprettet_av_kode = 'SYSTEM' then 1 end) as antall_av_system,
        count(case when kravlinje_s_id is not null and opprettet_av_kode = 'SAKSBEH' then 1 end) as antall_av_saksbehandler,
        count(case when kravlinje_s_id is not null and opprettet_av_kode = 'BRUKER' then 1 end) as antall_av_bruker
    from kravlinje_s_klassifisert
    group by kravhode_id, kravlinje_id
),

kravlinje_metode as (
    select
        kravhode_id,
        kravlinje_id,
        siste_dato_endret,
        antall_av_system,
        antall_av_saksbehandler,
        antall_av_bruker,
        case
            when antall_av_system > 0 and antall_av_saksbehandler > 0 then 'DEL_AUTO'
            when antall_av_system > 0 then 'AUTO'
            when antall_av_saksbehandler > 0 then 'MAN'
            when antall_av_bruker > 0 then 'AUTO'
            else 'UKJENT'
        end as behandling_metode
    from kravlinje_tellinger
),

kravhode_tellinger as (
    select
        kh.kravhode_id,
        kh.opprettet_av,
        kh.kravhode_dato_endret,
        count(kl.kravlinje_id) as antall_kravlinjer,
        coalesce(sum(kl.antall_av_system), 0) as antall_kravlinje_s_av_system,
        coalesce(sum(kl.antall_av_saksbehandler), 0) as antall_kravlinje_s_av_saksbehandler,
        coalesce(sum(kl.antall_av_bruker), 0) as antall_kravlinje_s_av_bruker,
        count(case when kl.behandling_metode = 'AUTO' then 1 end) as antall_auto_kravlinjer,
        count(case when kl.behandling_metode = 'DEL_AUTO' then 1 end) as antall_delauto_kravlinjer,
        count(case when kl.behandling_metode = 'MAN' then 1 end) as antall_man_kravlinjer,
        max(kl.siste_dato_endret) as siste_dato_endret
    from valgte_kravhoder kh
    left join kravlinje_metode kl
        on kh.kravhode_id = kl.kravhode_id
    group by kh.kravhode_id, kh.opprettet_av, kh.kravhode_dato_endret
)

select
    kravhode_id,
    opprettet_av as kravhode_opprettet_av,
    case
        when opprettet_av = 'BRUKER-FNR' then 'BRUKER'
        else {{ opprettet_av_kode('opprettet_av') }}
    end as kravhode_opprettet_av_kode,
    antall_kravlinjer,
    antall_kravlinje_s_av_system,
    antall_kravlinje_s_av_saksbehandler,
    antall_kravlinje_s_av_bruker,
    antall_auto_kravlinjer,
    antall_delauto_kravlinjer,
    antall_man_kravlinjer,
    case
        when antall_delauto_kravlinjer > 0 then 'DEL_AUTO'
        when antall_auto_kravlinjer > 0 and antall_man_kravlinjer > 0 then 'DEL_AUTO'
        when antall_auto_kravlinjer > 0 then 'AUTO'
        when antall_man_kravlinjer > 0 then 'MAN'
        else 'UKJENT'
    end as behandling_metode,
    siste_dato_endret,
    kravhode_dato_endret,
    cast(systimestamp at time zone 'UTC' as timestamp(9)) as kjoretidspunkt
from kravhode_tellinger
