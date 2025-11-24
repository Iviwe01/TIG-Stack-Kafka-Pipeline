SELECT "movieId", COUNT(*) as count FROM ratings GROUP BY "movieId" ORDER BY count DESC LIMIT 10
