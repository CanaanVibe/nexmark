CREATE TABLE datagen_columnar (
    event_type int,
    person ROW<
        id  BIGINT,
        name  VARCHAR,
        emailAddress  VARCHAR,
        creditCard  VARCHAR,
        city  VARCHAR,
        state  VARCHAR,
        `dateTime` TIMESTAMP(3),
        extra  VARCHAR>,
    auction ROW<
        id  BIGINT,
        itemName  VARCHAR,
        description  VARCHAR,
        initialBid  BIGINT,
        reserve  BIGINT,
        `dateTime`  TIMESTAMP(3),
        expires  TIMESTAMP(3),
        seller  BIGINT,
        category  BIGINT,
        extra  VARCHAR>,
    bid ROW<
        auction  BIGINT,
        bidder  BIGINT,
        price  BIGINT,
        channel  VARCHAR,
        url  VARCHAR,
        `dateTime`  TIMESTAMP(3),
        extra  VARCHAR>,
    -- Physical event-time column (filled by the source with the same value the classic
    -- computed CASE column would derive). A computed column here would need a Calc between
    -- the source and the watermark assigner that Auron declines (pass-throughs + CASE only),
    -- which would block whole-batch columnar emission from the source.
    `dateTime`  TIMESTAMP(3),
    WATERMARK FOR `dateTime` AS `dateTime` - INTERVAL '4' SECOND
) WITH (
    'connector' = 'nexmark-columnar',
    'first-event.rate' = '${TPS}',
    'next-event.rate' = '${TPS}',
    'events.num' = '${EVENTS_NUM}',
    'person.proportion' = '${PERSON_PROPORTION}',
    'auction.proportion' = '${AUCTION_PROPORTION}',
    'bid.proportion' = '${BID_PROPORTION}',
    'keep-alive' = '${KEEP_ALIVE}',
    'stop-at' = '${STOP_AT}',
    'max-emit-speed' = 'true',
    'batch-size' = '${COLUMNAR_BATCH_SIZE}',
    'gen-threads' = '${COLUMNAR_GEN_THREADS}'
);
