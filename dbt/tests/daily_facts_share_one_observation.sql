with daily_facts as (
    select 'price' as fact, player_key, date_key, extracted_at
    from {{ ref('fact_player_price') }}
    union all
    select 'ownership' as fact, player_key, date_key, extracted_at
    from {{ ref('fact_player_ownership') }}
)

select player_key, date_key
from daily_facts
group by player_key, date_key
having count_if(fact = 'price') <> 1
    or count_if(fact = 'ownership') <> 1
    or count(extracted_at) <> 2
    or count(distinct extracted_at) <> 1
