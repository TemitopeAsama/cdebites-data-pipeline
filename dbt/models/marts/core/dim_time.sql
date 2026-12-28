with
    times as (

        select
            minute_of_day,
            cast(floor(minute_of_day / 60) as integer) as hour,
            minute_of_day % 60 as minute

        from range(1440) as t(minute_of_day)

    )

select
    hour * 100 + minute as time_key,
    make_time(hour, minute, 0) as time_of_day,
    hour,
    minute,
    minute_of_day,

    case
        when hour between 0 and 5
        then 'Night'
        when hour between 6 and 11
        then 'Morning'
        when hour between 12 and 17
        then 'Afternoon'
        else 'Evening'
    end as day_part

from times
