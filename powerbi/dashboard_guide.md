# Power BI dashboard guide

This repository does not contain a `.pbix` file because Power BI Desktop is not installed in the current environment. The guide below specifies a report to build from the Gold models; it does not claim that a Power BI report has been executed.

## Connect

1. Start the local services with `docker compose up --build` after completing the local configuration in the README.
2. In Power BI Desktop, choose **Get data → PostgreSQL database**.
3. Connect to `localhost:5433`, database `spotify_warehouse`, and choose Import mode for a small personal dataset.
4. Load `gold.mart_daily_listening`, `gold.mart_artist_listening`, `gold.mart_track_listening`, and `gold.fact_plays`.

## Suggested one-page report

- Cards: `Total Listening Events`, `Days With Listening`, and `Average Events Per Day`.
- Line chart: `mart_daily_listening[date_day]` by `mart_daily_listening[play_events]`.
- Horizontal bar chart: artist name by artist listening events; sort descending and show the top 10.
- Horizontal bar chart: track name by track listening events; sort descending and show the top 10.
- Column chart: `fact_plays[day_of_week]` by count of `fact_plays[play_key]`.
- Column chart: `fact_plays[hour_utc]` by count of `fact_plays[play_key]`.
- Date slicer: `mart_daily_listening[date_day]`.

The date slicer filters the daily trend. The artist and track marts are separate aggregate tables and show all-time rankings in this simple layout; they are not filtered by the date slicer.

Use `play_events` as event counts. `duration_ms` is track metadata, not actual listened duration, so do not present it as listening minutes. The hourly column is UTC; label it clearly or convert to a chosen local time zone in a separately tested model.

## Measures

Copy the measures in `measures.dax` into Power BI. `Unique Tracks Per Day` is a sum of daily distinct counts and means track-days, not globally unique tracks. Use a distinct count of `fact_plays[track_id]` for a report-wide unique-track number.
