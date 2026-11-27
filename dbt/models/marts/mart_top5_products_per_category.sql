-- Exercise 2: top 5 products per category by revenue (window function)
select
    p.category,
    p.product_name,
    sum(f.quantity)     as units_sold,
    sum(f.total_amount) as revenue,
    row_number() over (partition by p.category order by sum(f.total_amount) desc) as rank_in_category
from {{ ref('fact_sales') }}  f
join {{ ref('dim_product') }} p on f.product_id = p.product_id
group by p.category, p.product_name
qualify rank_in_category <= 5
order by p.category, rank_in_category
