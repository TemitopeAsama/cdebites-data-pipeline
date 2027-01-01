with
    dates as (

        select cast(date_day as date) as date_day
        from
            generate_series(
                date '{{ var("calendar_start", "2026-01-01") }}',
                date '{{ var("calendar_end", "2030-12-31") }}',
                interval '1 day'
            ) as t(date_day)

    )

select
    cast(strftime(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    year(date_day) as year,
    quarter(date_day) as quarter,
    month(date_day) as month,
    monthname(date_day) as month_name,
    week(date_day) as week_of_year,
    isoyear(date_day) as iso_year,
    day(date_day) as day_of_month,
    isodow(date_day) as day_of_week,
    dayname(date_day) as day_name,
    isodow(date_day) in (6, 7) as is_weekend

from dates
