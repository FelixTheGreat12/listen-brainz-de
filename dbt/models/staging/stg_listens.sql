with source as (

    select * from {{ source('listenbrainz', 'raw_listens') }}

),

renamed as (

    select
        user_name,
        timestamp,
        recording_msid,
        nullif(trim(track_name), '')         as track_name,
        nullif(trim(artist_name), '')        as artist_name,
        nullif(trim(release_name), '')       as release_name,
        duration_ms,
        nullif(trim(submission_client), '')  as submission_client,
        recording_mbid,
        dump_id,
        date(timestamp)                      as listen_date,
        extract(hour from timestamp)         as listen_hour,
        extract(dayofweek from timestamp)    as listen_dayofweek
    from source

)

select * from renamed