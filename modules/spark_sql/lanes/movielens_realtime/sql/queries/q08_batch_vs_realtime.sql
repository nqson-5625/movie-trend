-- Query 8 — Batch vs Realtime theo phim (DATA_CONTRACT_Phase2 mục 8.1; Kickoff P4.5, phối hợp P2).
-- Hai nguồn trên CÙNG một timeline sự kiện, tách tại T = batch_cutoff_time của Batch run:
--   Batch    : batch_movie_daily, sự kiện < T (Module 04 đã cắt theo event_time < T).
--   Realtime : rt_movie của đúng MỘT :window_size, cửa sổ window_start >= T. Nếu có :rt_complete_through thì chỉ
--              lấy cửa sổ window_end <= mốc đó (mức "complete"); NULL = mọi cửa sổ sau T (mức "toàn bộ").
-- Không cộng hai size, không lấy cửa sổ RT trước T (đã nằm trong Batch) nên không đếm trùng. Job kiểm trước rằng
-- view Batch chỉ có một T và không cửa sổ RT nào cắt ngang T.
-- Replay MovieLens hiện có đều trước T thật (2018-10-01) nên phía Realtime của run thật rỗng.
-- Đếm là số rating trong đoạn đã phủ: phim không có ở một phía có count 0 ở phía đó (in_batch / in_realtime
-- cho biết phim có xuất hiện hay không). avg_rating = rating_sum / rating_count, không average-of-averages.
-- ID/name: movieId và entity_name luôn khác NULL (title Batch, hoặc 'MovieLens <movieId>' khi phim không có title,
-- vd. phim chỉ ở phía Realtime); title giữ nguyên giá trị Batch, có thể NULL.
-- Tham số: :window_size, :rt_complete_through (chuỗi UTC ...Z hoặc NULL).
WITH cutoff AS (
    SELECT MAX(batch_cutoff_time) AS batch_cutoff_time,
           MAX(batch_run_id) AS batch_run_id
    FROM batch_movie_daily
),
batch AS (
    SELECT d.movieId,
           SUM(d.interaction_count) AS interaction_count,
           SUM(d.rating_count) AS rating_count,
           SUM(d.rating_sum) AS rating_sum
    FROM batch_movie_daily d
    CROSS JOIN cutoff c
    WHERE CAST(d.date AS TIMESTAMP) < c.batch_cutoff_time
    GROUP BY d.movieId
),
realtime AS (
    SELECT r.movieId,
           SUM(r.interaction_count) AS interaction_count,
           SUM(r.rating_count) AS rating_count,
           SUM(r.rating_sum) AS rating_sum,
           COUNT(*) AS window_count
    FROM rt_movie r
    CROSS JOIN cutoff c
    WHERE r.window_size = :window_size
      AND r.window_start >= c.batch_cutoff_time
      AND (CAST(:rt_complete_through AS TIMESTAMP) IS NULL
           OR r.window_end <= CAST(:rt_complete_through AS TIMESTAMP))
    GROUP BY r.movieId
),
joined AS (
    SELECT COALESCE(b.movieId, r.movieId) AS movieId,
           b.movieId IS NOT NULL AS in_batch,
           r.movieId IS NOT NULL AS in_realtime,
           COALESCE(b.interaction_count, 0) AS batch_interaction_count,
           COALESCE(b.rating_count, 0) AS batch_rating_count,
           COALESCE(b.rating_sum, 0.0) AS batch_rating_sum,
           COALESCE(r.interaction_count, 0) AS rt_interaction_count,
           COALESCE(r.rating_count, 0) AS rt_rating_count,
           COALESCE(r.rating_sum, 0.0) AS rt_rating_sum,
           COALESCE(r.window_count, 0) AS rt_window_count
    FROM batch b
    FULL OUTER JOIN realtime r
      ON b.movieId = r.movieId
)
SELECT j.movieId,
       COALESCE(m.title, concat('MovieLens ', CAST(j.movieId AS STRING))) AS entity_name,
       m.title,
       j.in_batch,
       j.in_realtime,
       j.batch_interaction_count,
       j.batch_rating_sum,
       j.rt_interaction_count,
       j.rt_rating_sum,
       j.rt_window_count,
       j.batch_interaction_count + j.rt_interaction_count AS combined_interaction_count,
       j.batch_rating_count + j.rt_rating_count AS combined_rating_count,
       j.batch_rating_sum + j.rt_rating_sum AS combined_rating_sum,
       CASE WHEN j.batch_rating_count + j.rt_rating_count > 0
            THEN (j.batch_rating_sum + j.rt_rating_sum) / (j.batch_rating_count + j.rt_rating_count)
       END AS combined_avg_rating,
       :window_size AS window_size,
       c.batch_run_id,
       c.batch_cutoff_time,
       CAST(:rt_complete_through AS TIMESTAMP) AS rt_complete_through
FROM joined j
CROSS JOIN cutoff c
LEFT JOIN batch_movie m
  ON m.movieId = j.movieId
ORDER BY combined_interaction_count DESC, j.movieId ASC
