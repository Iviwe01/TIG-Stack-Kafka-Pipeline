# Logstash Data Directory

## Purpose
This directory contains data files that will be processed by Logstash pipelines.

## Movies Dataset

### Required File
Place your `movies.csv` file in this directory.

**Expected format:**
```csv
movieId,title,genres
1,Toy Story (1995),Adventure|Animation|Children|Comedy|Fantasy
2,Jumanji (1995),Adventure|Children|Fantasy
3,Grumpier Old Men (1995),Comedy|Romance
```

### Where to get the dataset
You can download the MovieLens dataset from:
- https://grouplens.org/datasets/movielens/

Common datasets:
- **MovieLens 100K**: Small dataset for testing (~100,000 ratings)
- **MovieLens 1M**: Medium dataset (~1 million ratings)
- **MovieLens 25M**: Large dataset (~25 million ratings)

### Sample Data
If you need to test the pipeline, you can create a sample `movies.csv`:

```csv
movieId,title,genres
1,Toy Story (1995),Adventure|Animation|Children|Comedy|Fantasy
2,Jumanji (1995),Adventure|Children|Fantasy
3,Grumpier Old Men (1995),Comedy|Romance
4,Waiting to Exhale (1995),Comedy|Drama|Romance
5,Father of the Bride Part II (1995),Comedy
```

## Important Notes

1. **File must be named exactly**: `movies.csv`
2. **Include CSV header**: First row should be column names
3. **File encoding**: UTF-8 is recommended
4. **File location**: Must be placed in this directory (`logstash/data/`)

## Docker Volume Mount

Make sure the `compose.yaml` includes this volume mount for the Logstash service:

```yaml
logstash:
  volumes:
    - ./logstash/data:/usr/share/logstash/data
```

This allows Logstash to access files in this directory from within the container.
