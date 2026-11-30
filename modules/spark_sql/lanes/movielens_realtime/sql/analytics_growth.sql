-- analytics_growth: lịch sử biến động cửa sổ ngắn của D4 (DATA_CONTRACT_Phase2 mục 5, 6, 6.2).
-- Grain (window_size, window_start, entity_type, entity_key): đúng một dòng cho MỖI source window của
-- rt_movie (entity movie) và rt_genre (entity genre). Hai size 10m/1h không bao giờ trộn với nhau.
--
-- previous = cửa sổ có window_start đúng bằng window_start - window_size, cùng entity và cùng size.
-- Không lấy cửa sổ gần nhất: kỳ liền trước không có dòng nào thì previous_window_present = false,
-- previous_window_count = NULL, trending_score = NULL (không đổi thành 0).
--   trending_score = (current_window_count - previous_window_count) / (previous_window_count + 1)
--
-- title chỉ là nhãn lấy từ view movie_reference (movieId, title, ref_version); không có trong reference thì
-- title = title_source = NULL. Dòng genre luôn có movieId = title = NULL.
-- Cặp ID/name cho dashboard: ID = entity_key (movie: movieId dạng chuỗi, genre: tên genre; dòng movie có thêm movieId),
-- name = entity_name luôn khác NULL: title, hoặc 'MovieLens <movieId>' khi thiếu title; dòng genre là tên genre.
-- avg_rating = rating_sum / rating_count của chính cửa sổ, làm tròn 4 chữ số như Spark Streaming.
-- Tham số: :timeline_mode (vd. 'replay_history'). Metadata chung (schema_version, analytics_run_id,
-- published_at) do job gắn sau, giống runner dùng chung.
WITH window_sizes AS (
    SELECT * FROM VALUES ('10m', 600), ('1h', 3600) AS s(window_size, size_seconds)
),
source_windows AS (
    SELECT 'movie' AS entity_type,
           CAST(movieId AS STRING) AS entity_key,
           movieId,
           CAST(NULL AS STRING) AS genre,
           window_start, window_end, window_size,
           interaction_count, rating_count, rating_sum, updated_at
    FROM rt_movie
    UNION ALL
    SELECT 'genre' AS entity_type,
           genre AS entity_key,
           CAST(NULL AS INT) AS movieId,
           genre,
           window_start, window_end, window_size,
           interaction_count, rating_count, rating_sum, updated_at
    FROM rt_genre
)
SELECT c.window_start,
       c.window_end,
       c.window_size,
       c.entity_type,
       c.entity_key,
       CASE WHEN c.entity_type = 'movie'
            THEN COALESCE(r.title, concat('MovieLens ', c.entity_key))
            ELSE c.genre
       END AS entity_name,
       c.movieId,
       c.genre,
       r.title,
       CASE WHEN r.title IS NOT NULL THEN concat('movie_reference/', r.ref_version) END AS title_source,
       c.interaction_count AS current_window_count,
       p.interaction_count AS previous_window_count,
       p.window_start IS NOT NULL AS previous_window_present,
       CASE WHEN p.window_start IS NOT NULL
            THEN CAST(c.interaction_count - p.interaction_count AS DOUBLE) / (p.interaction_count + 1)
       END AS trending_score,
       c.rating_count,
       c.rating_sum,
       ROUND(c.rating_sum / c.rating_count, 4) AS avg_rating,
       c.updated_at,
       :timeline_mode AS timeline_mode
FROM source_windows c
JOIN window_sizes s
  ON s.window_size = c.window_size
LEFT JOIN source_windows p
  ON p.entity_type = c.entity_type
 AND p.entity_key = c.entity_key
 AND p.window_size = c.window_size
 AND p.window_start = c.window_start - make_dt_interval(0, 0, 0, s.size_seconds)
LEFT JOIN movie_reference r
  ON c.entity_type = 'movie'
 AND r.movieId = c.movieId
