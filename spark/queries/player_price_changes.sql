WITH observations AS (
    SELECT
        season,
        player_id,
        player_name,
        slot,
        extracted_at,
        price,
        LAG(price) OVER (
            PARTITION BY season, player_id
            ORDER BY extracted_at, slot
        ) AS previous_price
    FROM silver_player_snapshots
)
SELECT
    season,
    player_id,
    player_name,
    slot,
    extracted_at,
    previous_price,
    price,
    price - previous_price AS price_change
FROM observations
WHERE previous_price IS NOT NULL AND price <> previous_price
ORDER BY extracted_at DESC, ABS(price - previous_price) DESC, season, player_id, slot
