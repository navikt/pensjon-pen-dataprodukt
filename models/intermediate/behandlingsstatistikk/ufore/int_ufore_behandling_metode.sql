{{
    config(
        materialized='table',
        incremental_strategy='merge',
        unique_key='kravhode_id',
    )
}}

with
ref_sak_ufore as (
    select sak_id from {{ ref('stg_t_sak') }}
    where k_sak_t = 'UFOREP'
),

ref_kravhode as (
    select
        sak_id,
        kravhode_id,
        opprettet_av,
        dato_endret
    from {{ ref('stg_t_kravhode') }}
),

ref_kravlinje as (
    select
        kravhode_id,
        kravlinje_id
    from {{ ref('stg_t_kravlinje') }}
),

ref_kravlinje_s as (
    select * from {{ ref('stg_t_kravlinje_s') }}
),

{% if is_incremental() %}
    vannmerke as (
        select coalesce(max(siste_dato_endret), timestamp '1900-01-01 00:00:00') as tidsstempel
        from {{ this }}
    ),

    endrede_kravhoder as (
        select kl.kravhode_id
        from ref_kravlinje_s kls
        inner join ref_kravlinje kl
            on kls.kravlinje_id = kl.kravlinje_id
        where kls.dato_endret >= (select v.tidsstempel from vannmerke v)
    ),
{% endif %}

kravlinje_s_ufore as (
    select
        kl.kravhode_id,
        kls.kravlinje_id,
        kls.opprettet_av,
        kls.dato_endret,
        {{ opprettet_av_kode('kls.opprettet_av') }} as opprettet_av_kode

    from ref_kravlinje_s kls

    inner join ref_kravlinje kl
        on kls.kravlinje_id = kl.kravlinje_id

    inner join ref_kravhode kh
        on kl.kravhode_id = kh.kravhode_id

    -- Kun uføresaker
    inner join ref_sak_ufore s
        on kh.sak_id = s.sak_id

    {% if is_incremental() %}
        where exists (
            select 1
            from endrede_kravhoder ekh
            where ekh.kravhode_id = kl.kravhode_id
        )
    {% endif %}

),

kravlinje_s_opprettet_av as (
    select
        kravhode_id,
        kravlinje_id,
        max(dato_endret) as siste_dato_endret,
        count(
            case when opprettet_av_kode = 'SYSTEM' then 1 end
        ) as antall_av_system,
        count(
            case when opprettet_av_kode = 'SAKSBEH' then 1 end
        ) as antall_av_saksbehandler,
        count(
            case when opprettet_av_kode = 'BRUKER' then 1 end
        ) as antall_av_bruker
    from kravlinje_s_ufore

    group by
        kravhode_id,
        kravlinje_id
),

kravlinje_behandling_metode as (
    select
        kravhode_id,
        kravlinje_id,
        siste_dato_endret,
        antall_av_system,
        antall_av_saksbehandler,
        antall_av_bruker,
        case
            when antall_av_system > 0 and antall_av_saksbehandler > 0
                then 'DELAUTOMATISK'
            when antall_av_system > 0
                then 'AUTOMATISK'
            when antall_av_saksbehandler > 0
                then 'MANUELL'
            when antall_av_system = 0 and antall_av_saksbehandler = 0 and antall_av_bruker > 0
                then 'AUTOMATISK'
        end as behandling_metode

    from kravlinje_s_opprettet_av

),


krav_behandling_av as (
    select
        kravhode_id,
        max(siste_dato_endret) as siste_dato_endret,
        count(kravlinje_id) as antall_kravlinjer,
        sum(antall_av_system) as antall_kravlinje_s_av_system,
        sum(antall_av_saksbehandler) as antall_kravlinje_s_av_saksbehandler,
        sum(antall_av_bruker) as antall_kravlinje_s_av_bruker,
        count(case when behandling_metode = 'AUTOMATISK' then 1 end) as antall_auto_kravlinjer,
        count(case when behandling_metode = 'DELAUTOMATISK' then 1 end) as antall_delauto_kravlinjer,
        count(case when behandling_metode = 'MANUELL' then 1 end) as antall_man_kravlinjer

    from kravlinje_behandling_metode

    group by kravhode_id
),

krav_behandling_metoder as (
    select
        kba.kravhode_id,
        kba.siste_dato_endret,
        kh.opprettet_av as kravhode_opprettet_av,
        {{ opprettet_av_kode('kh.opprettet_av') }} as kravhode_opprettet_av_kode,
        kba.antall_kravlinjer,
        kba.antall_kravlinje_s_av_system,
        kba.antall_kravlinje_s_av_saksbehandler,
        kba.antall_kravlinje_s_av_bruker,
        kba.antall_auto_kravlinjer,
        kba.antall_delauto_kravlinjer,
        kba.antall_man_kravlinjer,
        case
            when kba.antall_delauto_kravlinjer > 0
                then 'DELAUTOMATISK'
            when kba.antall_auto_kravlinjer > 0 and kba.antall_man_kravlinjer > 0
                then 'DELAUTOMATISK'
            when kba.antall_auto_kravlinjer > 0 and kba.antall_man_kravlinjer = 0
                then 'AUTOMATISK'
            when kba.antall_man_kravlinjer > 0 and kba.antall_auto_kravlinjer = 0
                then 'MANUELL'
            else 'UKJENT'
        end as behandling_metode
    from krav_behandling_av kba

    inner join ref_kravhode kh
        on kba.kravhode_id = kh.kravhode_id
)

select
    kravhode_id,
    kravhode_opprettet_av,
    kravhode_opprettet_av_kode,
    antall_kravlinjer,
    antall_kravlinje_s_av_system,
    antall_kravlinje_s_av_saksbehandler,
    antall_kravlinje_s_av_bruker,
    antall_auto_kravlinjer,
    antall_delauto_kravlinjer,
    antall_man_kravlinjer,
    behandling_metode,
    siste_dato_endret,
    cast(systimestamp at time zone 'UTC' as timestamp(9)) as kjoretidspunkt

from krav_behandling_metoder
