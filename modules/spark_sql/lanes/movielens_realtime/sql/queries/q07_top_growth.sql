-- Query 7 — Top phim/thể loại tăng (DATA_CONTRACT_Phase2 mục 8.1, mục 5).
-- Đọc view analytics_growth (history). Đúng MỘT window_size và MỘT window_start: previous đã là cửa sổ liền kề
-- chính xác (window_start - window_size) nên không so hai size hay hai cửa sổ không liền kề.
-- Xếp hạng: trending_score giảm dần, hòa thì current_window_count giảm dần, rồi movieId / entity_key tăng dần.
-- Previous thiếu: trending_score NULL, không coi là 0. Các dòng này không có hạng (rank_in_window NULL) và chỉ
-- xuất hiện khi :include_missing_previous = true, đứng sau mọi dòng có hạng.
-- Tham số: :window_size, :window_start (chuỗi UTC ...Z), :entity_type ('movie' | 'genre'), :top_n,
--          :include_missing_previous (boolean).
WITH picked AS (
    SELECT *
    FROM analytics_growth
    WHERE window_size = :window_size
      AND window_start = CAST(:window_start AS TIMESTAMP)
      AND entity_type = :entity_type
),
ranked AS (
    SELECT *,
           CASE WHEN previous_window_present THEN
               ROW_NUMBER() OVER (
                   PARTITION BY previous_window_present
                   ORDER BY trending_score DESC, current_window_count DESC, movieId ASC NULLS LAST, entity_key ASC)
           END AS rank_in_window
    FROM picked
)
SELECT rank_in_window,
       entity_type,
       entity_key,
       entity_name,
       movieId,
       genre,
       title,
       current_window_count,
       previous_window_count,
       previous_window_present,
       trending_score,
       avg_rating,
       window_size,
       window_start,
       window_end
FROM ranked
WHERE rank_in_window <= :top_n
   OR (:include_missing_previous AND NOT previous_window_present)
ORDER BY rank_in_window ASC NULLS LAST, current_window_count DESC, movieId ASC NULLS LAST, entity_key ASC
