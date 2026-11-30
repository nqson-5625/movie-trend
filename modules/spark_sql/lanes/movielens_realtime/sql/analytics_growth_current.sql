-- analytics_growth_current: current snapshot của D4 (DATA_CONTRACT_Phase2 mục 2.1, 6, 6.2 bước 1-3).
-- Đọc view growth_history = một history generation đã ghim (mọi dòng cùng analytics_run_id, do job kiểm).
--
-- Bước 1 (complete boundary): với mỗi size s, W_s = max(window_start) trong các cửa sổ có
--   window_end <= :source_complete_through. Cửa sổ mới hơn nhưng chưa complete không bao giờ được chọn.
-- Bước 2 (consistent read): lấy TOÀN BỘ dòng movie + genre của đúng (s, W_s). Previous/score đã được tính
--   trong history từ W_s - s, nên chỉ chép nguyên business fields, không tính lại.
-- Bước 3: gắn snapshot_version, selected_window_start (= window_start), source_complete_through và
--   history_analytics_run_id. Metadata chung (schema_version, analytics_run_id, published_at) do job gắn sau.
-- Tham số: :source_complete_through (chuỗi UTC ...Z), :snapshot_version.
WITH boundary AS (
    SELECT CAST(:source_complete_through AS TIMESTAMP) AS source_complete_through
),
selected AS (
    SELECT h.window_size, MAX(h.window_start) AS selected_window_start
    FROM growth_history h
    CROSS JOIN boundary b
    WHERE h.window_end <= b.source_complete_through
    GROUP BY h.window_size
)
SELECT h.window_start,
       h.window_end,
       h.window_size,
       h.entity_type,
       h.entity_key,
       h.entity_name,
       h.movieId,
       h.genre,
       h.title,
       h.title_source,
       h.current_window_count,
       h.previous_window_count,
       h.previous_window_present,
       h.trending_score,
       h.rating_count,
       h.rating_sum,
       h.avg_rating,
       h.updated_at,
       h.timeline_mode,
       :snapshot_version AS snapshot_version,
       s.selected_window_start,
       b.source_complete_through,
       h.analytics_run_id AS history_analytics_run_id
FROM growth_history h
JOIN selected s
  ON h.window_size = s.window_size
 AND h.window_start = s.selected_window_start
CROSS JOIN boundary b
