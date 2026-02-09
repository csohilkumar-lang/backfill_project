class BackfillClicks < HHAzkabanJob

  def self.use_spark
    true
  end

  def self.use_yarn
    true
  end

  def self.yarn_queue
    'root.test.growth.wpa.reporting'
  end

  def run
    set_env
    @extra_options = @extra_options || {}
    $source_table_name=(@extra_options[:table] or nil)
    $phase=(@extra_options[:phase] or nil)

    def self.skip_create
      true
    end

    def self.table_name
      'root.test.growth.wpa.reporting'
    end

    def self.extra_params(from_date, to_date)
      {
        :date_start => from_date,
      }
    end

    def self.source_table
      if $source_table_name == "crs_logs"
        "crs_clicks_backfill"
      elsif $source_table_name == "crs_logs"
        "#{$source_table_name}"
      else
        "wpa_clicks_raw_secor"
      end
    end

    def self.data_field
      if $source_table_name == nil
        "ds"
      else
        "dt as ds, hr as hour"
      end
    end

    def self.data_hour_fields
      if $source_table_name == nil
        "dt as ds, hr as hour"
      else
        "dt as ds, hr as hour"
      end
    end

    def self.populate
      if $phase == "prod"
        self.populate_prod
      else
        self.populate_temp
      end
    end

    def self.populate_temp
      <<-eos
        add jar gs://adtech-wpa/hive-jars/elasticsearch-spark-20_2_12-8.0.0-SNAPSHOT.jar;
        set hive.exec.scratchdir=hdfs:///tmp;
        set hive.exec.dynamic.partition.mode=nonstrict;

        CREATE TEMPORARY FUNCTION backfill_glass_clicks AS 'com.walmartlabs.ads.roar.udf.events.GlassClicksTransformerUDF';

        INSERT OVERWRITE TABLE #{$default_hive_db}.#{self.table_name} PARTITION(ds, hour)
        SELECT
          A.line,
          A.partition_epoch_hourtenth,
          if(get_json_object(A.line, '$.tenant') is not NULL and get_json_object(A.line, '$.tenant') <> '', get_json_object(A.line, '$.tenant'), 'WMT') as tenant,
          A.ds as ds,
          A.hour as hour,
          A.host as host
        FROM (
          SELECT parse_click(line) as line,
            partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            IF(hour < 10, concat('0',hour), hour) AS hour,
            'backfill' AS host
          FROM wpa.hourly_crs_events_v2
          WHERE ds = '#{$ds}'
            AND hour between '#{$start_hour}' and '#{$end_hour}'
            AND ds = '#{$ds}'
        UNION ALL
          SELECT backfill_glass_clicks(line, '#{event}') AS line,
            partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) AS ds,
            IF(hour < 10, concat('0',hour), hour) AS hour,
            'backfill' AS host
          FROM wpa.hourly_crs_events_v2
          WHERE ds = '#{$ds}'
            AND hour between '#{$start_hour}' and '#{$end_hour}'
            UNION ALL
          SELECT backfill_glass_clicks(line, '#{glass}') AS line,
            partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) AS ds,
            IF(hour < 10, concat('0',hour), hour) AS hour,
            'backfill' AS host
          FROM wpa.hourly_crs_events_v2
          WHERE ds = '#{$ds}'
            AND hour between '#{$start_hour}' and '#{$end_hour}'
        ) A
        WHERE length(A.line) > 0
        DISTRIBUTE BY ds, hour, host, partition_epoch_hourtenth;
      eos
    end

    def click_hql(ds, start_hour, end_hour)
      <<-eos

        CREATE TEMPORARY FUNCTION json_array_to_map AS 'com.walmart.platform.pulse.udf.GenericUDFJsonArrayToMap';

        def click_hql(ds, start_hour, end_hour)
          CREATE TEMPORARY FUNCTION json_array_to_map AS 'com.walmart.platform.pulse.udf.GenericUDFJsonArrayToMap';

          INSERT OVERWRITE TABLE wpa.wpa_clicks_backfill PARTITION (tenant, ds, hour, host)
          SELECT
            a.line,
            a.partition_epoch_hourtenth,
            if(get_json_object(a.line, '$.tenant') is not NULL and get_json_object(a.line, '$.tenant') <> '', get_json_object(a.line, '$.tenant'), 'WMT') as tenant,
            a.ds as ds,
            a.hour as hour,
            a.host as host
          FROM (
            SELECT parse_click(line) as line,
              partition_epoch_hourtenth,
              substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
              IF(hour < 10, concat('0',hour), hour) AS hour,
              'backfill' as host
            FROM wpa.hourly_crs_events_v2
            WHERE ds = '#{ds}'
              AND hour between '#{start_hour}' and '#{end_hour}'
              UNION ALL
            SELECT backfill_glass_clicks(line, '#{glass}') AS line,
              partition_epoch_hourtenth,
              substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) AS ds,
              IF(hour < 10, concat('0',hour), hour) AS hour,
              'backfill' AS host
            FROM wpa.hourly_crs_events_v2
            WHERE ds = '#{ds}'
              AND hour between '#{start_hour}' and '#{end_hour}'
          ) a
          WHERE length(a.line) > 0
          DISTRIBUTE BY ds, hour, host, partition_epoch_hourtenth
      eos
    end

    def views_hql(epoch_start, epoch_end)
      <<-eos
        CREATE TEMPORARY FUNCTION parse_hubble_rum_views AS 'com.walmartlabs.ads.roar.udf.events.HubbleRumAdsViewEventTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_rweb_activity as 'com.walmart.ads.sp.roar.udf.activity.GlassRwebActivityEventTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_app_activity as 'com.walmart.ads.sp.roar.udf.activity.AppActivityNativeTransformerUDF';
        CREATE TEMPORARY FUNCTION json_array_to_map AS 'com.walmart.platform.pulse.udf.GenericUDFJsonArrayToMap';

        INSERT OVERWRITE TABLE wpa.wpa_views_backfill PARTITION (tenant, ds, hour, host)
        SELECT
          A.line as line,
          A.partition_epoch_hourtenth,
          if(get_json_object(A.line, '$.tenant') is not NULL and get_json_object(A.line, '$.tenant') <> '', get_json_object(A.line, '$.tenant'), 'WMT') as tenant,
          A.ds as ds,
          A.hour as hour,
          A.host as host
        FROM (
          SELECT parse_hubble_rum_views(line) as line,
            partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            IF(hour < 10, concat('0',hour), hour) AS hour,
            'backfill' AS host
          FROM #{$hubble_by_host_table}
          WHERE partition_epoch_hourtenth >= #{epoch_start}
            AND partition_epoch_hourtenth <= #{epoch_end}
            AND partition_host = '#{BROWSER_PARTITION_HOST}'
            and query_map['a'] = 'ads' and query_map['name'] = '#{IN_VIEW}' and query_map['ctx']='splatst'
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) <> ''
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) <> ''
          UNION ALL
          SELECT backfill_rweb_activity(request_start_time, remote_address, query_map, cookie_map, '#{IN_VIEW}') as line,
            partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            IF(hour < 10, concat('0',hour), hour) AS hour,
            0 AS tag
          FROM #{$hubble_by_host_table}
          WHERE partition_epoch_hourtenth >= #{epoch_start}
            AND partition_epoch_hourtenth <= #{epoch_end}
            AND partition_host = '#{BROWSER_PARTITION_HOST}'
            AND request_uri = '/rum.gif' AND line like '%{app}inW%' AND line like '%thankyou%'
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) <> ''
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) <> ''
          UNION ALL
          SELECT backfill_glass_clicks(line, '#{event}') AS line,
            partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) AS ds,
            IF(hour < 10, concat('0',hour), hour) AS hour,
            'backfill' AS host from wpa.hourly_crs_events_v2
          WHERE ds = '#{ds}'
            AND hour between '#{start_hour}' and '#{end_hour}'
        ) A
        WHERE length(a.line) > 0
        distribute by ds, hour, host, partition_epoch_hourtenth;
      eos
    end

    def impression_sql(epoch_start, epoch_end)
      <<-eos
        CREATE TEMPORARY FUNCTION parse_hubble_run_impression AS 'com.walmartlabs.ads.roar.udf.events.HubbleRumAdsImpressionEventTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_rweb_activity as 'com.walmart.ads.sp.roar.udf.activity.GlassRwebActivityEventTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_app_activity as 'com.walmart.ads.sp.roar.udf.activity.AppActivityNativeTransformerUDF';
        CREATE TEMPORARY FUNCTION json_array_to_map AS 'com.walmart.platform.pulse.udf.GenericUDFJsonArrayToMap';

        INSERT OVERWRITE TABLE wpa.wpa_impressions_backfill PARTITION (tenant, ds, hour, host)
        SELECT
          a.line,
          a.partition_epoch_hourtenth,
          if(get_json_object(a.line, '$.tenant') is not NULL and get_json_object(a.line, '$.tenant') <> '', get_json_object(a.line, '$.tenant'), 'WMT') as tenant,
          a.ds as ds,
          a.hour as hour,
          a.host as host from
        (
          SELECT parse_hubble_run_impression(line) AS line,
            partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) AS hour,
            from #{$hubble_by_month_table}
          WHERE partition_epoch_hourtenth >= #{epoch_start}
            AND partition_epoch_hourtenth <= #{epoch_end}
            AND partition_host='#{BROWSER_PARTITION_HOST}'
            AND query_map['a'] = 'ADS_SHOWN'
            and substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) <> ''
          UNION ALL
          SELECT backfill_app_activity(line, '#{event}') as line, partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) AS hour,
            'backfill' AS host,
            partition_epoch_hourtenth
          FROM #{$hubble_by_host_table}
          WHERE partition_host='#{APP_PARTITION_HOST}' and
            partition_epoch_hourtenth >= #{epoch_start} and
            partition_epoch_hourtenth <= #{epoch_end}
            AND query_map['a'] = 'ADS_PAGINATION'
            and get_json_object(line, '$.request.event.event') = 'modulesImpression'
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) <> ''
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) <> ''
        ) A
        WHERE length(A.line) > 0
        DISTRIBUTE BY ds, hour, partition_epoch_hourtenth
      eos
    end

    def orders_hql(epoch_start, epoch_end)
      <<-eos
        CREATE TEMPORARY FUNCTION json_array_to_map AS 'com.walmart.platform.pulse.udf.GenericUDFJsonArrayToMap';
        WITH all_orders AS (
          WHERE partition_host = '#{APP_PARTITION_HOST}'
            AND request_url = '/rum.gif' and line like '%{app}inW%' AND line like '%thankyou%'
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) <> ''
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) <> ''
        )
        INSERT OVERWRITE TABLE wpa.wpa_orders_backfill PARTITION (tenant, ds, hour, host)
        SELECT
          order_line,
          partition_epoch_hourtenth,
          if(get_json_object(order_line, '$.tenant') is not NULL and get_json_object(order_line, '$.tenant') <> '', get_json_object(order_line, '$.tenant'), 'WMT') as tenant,
          ds,
          hour,
          'backfill' AS host
        FROM all_orders
        WHERE length(order_line) > 0
        distribute by ds, hour, host, partition_epoch_hourtenth;
      eos
    end

    def anivia_hql(anivia_table, isVisible, partition_utc_month, epoch_start, epoch_end)
      event = "unknown"
      if(isVisible.eql? "true")
        event = "IN_VIEW"
      elsif (isVisible.eql? "false")
        event = IMPRESSION
      end
      <<-eos
        CREATE TEMPORARY FUNCTION parse_hubble_rum_ads_not_available AS 'com.walmartlabs.ads.roar.udf.events.HubbleRumAdsNotAvailableEventTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_rweb_activity as 'com.walmart.ads.sp.roar.udf.activity.GlassRwebActivityEventTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_app_activity as 'com.walmart.ads.sp.roar.udf.activity.AppActivityNativeTransformerUDF';
        CREATE TEMPORARY FUNCTION json_array_to_map AS 'com.walmart.platform.pulse.udf.GenericUDFJsonArrayToMap';

        INSERT OVERWRITE TABLE wpa.#{anivia_table}_backfill PARTITION (tenant, ds, hour, host)
        select a.line,
          a.partition_epoch_hourtenth,
          if(get_json_object(a.line, '$.tenant') is not NULL and get_json_object(a.line, '$.tenant') <> '', get_json_object(a.line, '$.tenant'), 'WMT') as tenant,
          a.ds,
          a.hour,
          'backfill' as host from
        (
          SELECT anivia_parser(line, #{isVisible}) as line, partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) AS hour
          from #{$hubble_by_month_table}
          where partition_host='#{APP_PARTITION_HOST}' and
            partition_epoch_hourtenth >= #{epoch_start} and
            partition_epoch_hourtenth <= #{epoch_end}
            and request_uri = '/rum.gif' and line like '%{app}inW%' and line like '%thankyou%'
            and line like '%%(event)%%'
            and get_json_object(line, '$.request.event.event') = 'modulesImpression'
            and get_json_object(line, '$.request.event.adsEventType') = '#{NOT_AVAILABLE}'
        UNION ALL
          select backfill_app_activity(line, '#{NOT_AVAILABLE}') as line, partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) AS hour,
            'backfill' AS host,
            partition_epoch_hourtenth
          FROM #{$hubble_by_host_table}
          where partition_host='#{APP_PARTITION_HOST}' and
            partition_epoch_hourtenth >= #{epoch_start} and
            partition_epoch_hourtenth <= #{epoch_end}
            and request_uri = '/rum.gif' and line like '%%plainW%%' and line like '%%adList%%'
            and line like '%%(event)%%'
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) <> ''
            AND substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) <> ''
        ) a
        WHERE length(a.line) > 0
        distribute by ds, hour, host, partition_epoch_hourtenth;
      eos
    end

    def ads_not_available_hql(partition_utc_month, epoch_start, epoch_end)
      event = "notOnAvAvailable"
      <<-eos
        CREATE TEMPORARY FUNCTION anivia_parser AS 'com.walmartlabs.ads.roar.udf.events.AniviaEventsTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_rweb_orders as 'com.walmart.ads.sp.roar.udf.order.GlassRwebOrderEventTransformerUDF';
        CREATE TEMPORARY FUNCTION backfill_app_orders as 'com.walmart.ads.sp.roar.udf.order.AppOrderEventTransformerUDF';
        CREATE TEMPORARY FUNCTION json_array_to_map AS 'com.walmart.platform.pulse.udf.GenericUDFJsonArrayToMap';

        INSERT OVERWRITE TABLE wpa.wpa_ads_not_available_backfill PARTITION (tenant, ds, hour, host)
        SELECT
          select a.line,
          a.partition_epoch_hourtenth,
          if(get_json_object(a.line, '$.tenant') is not NULL and get_json_object(a.line, '$.tenant') <> '', get_json_object(a.line, '$.tenant'), 'WMT') as tenant,
          a.ds,
          a.hour,
          'backfill' as host from
        (
          SELECT anivia_parser(line, false) as line, partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) AS hour
          from #{$hubble_by_host_table}
          where partition_host='#{APP_PARTITION_HOST}' and
            partition_epoch_hourtenth >= #{epoch_start} and
            partition_epoch_hourtenth <= #{epoch_end}
            and query_map['a'] = 'ADS_NOT_AVAILABLE'
            and get_json_object(line, '$.request.event.type') = 'adsNotAvailable' or
            get_json_object(line, '$.request.event.ads_event_type') = 'adsNotAvailable' or
            get_json_object(line, '$.request.event.adsEventType') = 'ads_not_available' )
          UNION ALL
          SELECT backfill_rweb_activity(request_start_time, remote_address, query_map, cookie_map, '#{NOT_AVAILABLE}') as line, partition_epoch_hourtenth,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 0, 10) as ds,
            substr(timestamp_to_pacificz(CAST(CAST(partition_epoch_hourtenth as BIGINT) * CAST(360000 as BIGINT) as string)), 12, 2) AS hour,
            'backfill' AS host,
            partition_epoch_hourtenth
          from #{$hubble_by_host_table}
          WHERE partition_host='#{APP_PARTITION_HOST}' and
            partition_epoch_hourtenth >= #{epoch_start} and
            partition_epoch_hourtenth <= #{epoch_end}
            and request_uri = '/rum.gif' and line like '%%{event}%%'
            and line like '%%(plain)%%'
        ) A
        WHERE length(a.line) > 0
        distribute by ds, hour, host, partition_epoch_hourtenth;
      eos
    end
  end

  main(__FILE__)
end
