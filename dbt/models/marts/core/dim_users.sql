select user_id, city, signup_at, cast(signup_at as date) as signup_date, account_status

from {{ ref('stg_users') }}
