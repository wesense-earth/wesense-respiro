const { createClient } = require('@clickhouse/client');
const fs = require('fs');
const https = require('https');

const { sameSetting } = require('./deployment-setting');
const { shadingReadings } = require('./sea-level');
const { latestRadio } = require('../public/radio');
const SAME_SETTING = sameSetting();

class ClickHouseClient {
    constructor() {
        this.client = null;
        this.connected = false;
    }

    async connect({ quiet = false } = {}) {
        try {
            const host = process.env.CLICKHOUSE_HOST || 'localhost';
            const tlsEnabled = process.env.TLS_ENABLED === 'true';
            const port = tlsEnabled ? '8443' : (process.env.CLICKHOUSE_PORT || '8123');
            const protocol = tlsEnabled ? 'https' : 'http';
            const database = process.env.CLICKHOUSE_DATABASE || 'wesense';
            const username = process.env.CLICKHOUSE_USERNAME || 'wesense';
            const password = process.env.CLICKHOUSE_PASSWORD || '';

            const clientOpts = {
                url: `${protocol}://${host}:${port}`,
                database,
                username,
                password,
                request_timeout: 300000,  // 5 minutes for background precomputation queries
            };

            // Trust deployment CA for self-signed certs
            if (tlsEnabled) {
                const caFile = process.env.TLS_CA_CERTFILE;
                if (caFile && fs.existsSync(caFile)) {
                    clientOpts.tls = {
                        ca_cert: fs.readFileSync(caFile),
                    };
                }
            }

            this.client = createClient(clientOpts);

            // Test connection
            const result = await this.client.query({ query: 'SELECT 1' });
            await result.json();

            this.connected = true;
            console.log(`Connected to ClickHouse at ${host}:${port}/${database}`);
            return true;

        } catch (error) {
            if (!quiet) {
                console.error('Failed to connect to ClickHouse:', error.message);
            }
            this.connected = false;
            return false;
        }
    }

    _requireConnection() {
        if (!this.connected || !this.client) {
            throw new Error('ClickHouse not connected');
        }
    }

    /**
     * Build a WHERE clause from an optional time range and an optional device list.
     * Filtering on device_id lets ClickHouse use the table's primary key
     * (device_id, reading_type, timestamp) and read only those devices' data,
     * which keeps all-time queries cheap.
     */
    _buildReadingsWhere(timeRange, deviceIds = null) {
        const conditions = [SAME_SETTING];
        const query_params = {};

        const interval = this._parseTimeRange(timeRange);
        if (interval) {
            conditions.push(`timestamp > now() - INTERVAL ${interval}`);
        }
        if (deviceIds) {
            conditions.push('device_id IN {deviceIds:Array(String)}');
            query_params.deviceIds = deviceIds;
        }

        return {
            whereClause: conditions.length ? `WHERE ${conditions.join(' AND ')}` : '',
            query_params
        };
    }

    /**
     * Latest reading per device per reading_type.
     * @param {string} timeRange - e.g. '24h', '7d', or 'all' for no time filter
     * @param {string[]|null} deviceIds - restrict to these devices (null = whole network)
     */
    async queryLatestSensors(timeRange = '24h', deviceIds = null) {
        this._requireConnection();

        try {
            // Latest reading per device per reading_type from wesense.sensor_latest
            // (migration 011): a few rows per sensor, kept current on every insert,
            // instead of a scan of sensor_readings. A time range keeps sensors whose
            // latest reading falls inside it, as the scan did.
            const interval = this._parseTimeRange(timeRange);
            const query_params = deviceIds ? { deviceIds } : {};
            const query = `
                SELECT
                    device_id,
                    reading_type,
                    argMaxMerge(value) as latest_value,
                    argMaxMerge(reading_type_name) as reading_type_name,
                    max(latest_timestamp) as latest_timestamp,
                    argMaxMerge(latitude) as latitude,
                    argMaxMerge(longitude) as longitude,
                    argMaxMerge(geo_country) as geo_country,
                    argMaxMerge(geo_subdivision) as geo_subdivision,
                    argMaxMerge(node_name) as node_name,
                    argMaxMerge(board_model) as board_model,
                    argMaxMerge(data_source) as data_source,
                    argMaxMerge(data_source_name) as data_source_name,
                    argMaxMerge(sensor_model) as sensor_model,
                    argMaxMerge(unit) as unit,
                    argMaxMerge(deployment_location) as deployment_location,
                    argMaxMerge(node_info) as node_info,
                    argMaxMerge(node_info_url) as node_info_url,
                    argMaxMerge(lora_radio) as lora_radio,
                    argMaxMerge(firmware_version) as firmware_version
                FROM wesense.sensor_latest
                ${deviceIds ? 'WHERE device_id IN {deviceIds:Array(String)}' : ''}
                GROUP BY device_id, reading_type
                ${interval ? `HAVING max(latest_timestamp) > now() - INTERVAL ${interval}` : ''}
                ORDER BY device_id, reading_type
                SETTINGS prefer_column_name_to_alias = 1
            `;

            // Readings and each device's effective deployment type, in parallel
            const [sensorResult, deploymentTypes] = await Promise.all([
                this.client.query({ query, format: 'JSONEachRow', query_params }),
                this.queryDeviceDeploymentTypes(deviceIds)
            ]);

            const rows = await sensorResult.json();

            // Group by device_id
            const sensorData = {};

            const newest = {};
            for (const row of rows) {
                const deviceId = row.device_id;
                newest[deviceId] = latestRadio(newest[deviceId], row);

                if (!sensorData[deviceId]) {
                    const types = deploymentTypes[deviceId];
                    // A remote classification supplies name and position only where
                    // the device's own readings have none
                    const noPosition = !row.latitude && !row.longitude;
                    sensorData[deviceId] = {
                        latitude: noPosition && types?.classified_latitude != null ? types.classified_latitude : row.latitude,
                        longitude: noPosition && types?.classified_longitude != null ? types.classified_longitude : row.longitude,
                        geo_country: row.geo_country,
                        geo_subdivision: row.geo_subdivision,
                        node_name: row.node_name || types?.classified_node_name || '',
                        data_source: row.data_source,
                        deployment_location: row.deployment_location,
                        deployment_type: types?.deployment_type || '',
                        deployment_type_source: types?.deployment_type_source || '',
                        node_info: row.node_info,
                        node_info_url: row.node_info_url,
                        readings: {}
                    };
                }

                // Add reading (convert timestamp to ISO format for browser parsing)
                sensorData[deviceId].readings[row.reading_type] = {
                    value: row.latest_value,
                    timestamp: this._toISOString(row.latest_timestamp),
                    unit: row.unit || this._getDefaultUnit(row.reading_type),
                    reading_type_name: row.reading_type_name || '',
                    sensor_model: row.sensor_model
                };
            }

            // What the device is and runs comes from its newest reading: a type it has stopped
            // sending would otherwise report an old board or firmware
            for (const [deviceId, { lora_radio, board_model, firmware_version }] of Object.entries(newest)) {
                Object.assign(sensorData[deviceId], { lora_radio, board_model, firmware_version });
            }

            console.log(`Fetched ${Object.keys(sensorData).length} devices from ClickHouse`);
            return sensorData;

        } catch (error) {
            console.error('Failed to query latest sensors:', error.message);
            throw error;
        }
    }

    async querySparklineData(timeRange = '24h', pointsPerDevice = 48, deviceIds = null) {
        this._requireConnection();

        try {
            const { whereClause, query_params } = this._buildReadingsWhere(timeRange, deviceIds);

            // Determine bucket size based on time range for proper aggregation
            // This ensures we get meaningful data points across the entire time range
            const bucketConfig = this._getSparklineBucketConfig(timeRange);

            let query;
            if (bucketConfig.useBuckets) {
                // Use time-bucketed aggregation for longer time ranges
                query = `
                    SELECT
                        device_id,
                        reading_type,
                        groupArray(avg_value) as values,
                        groupArray(bucket_time) as timestamps
                    FROM (
                        SELECT
                            device_id,
                            reading_type,
                            toStartOfInterval(timestamp, INTERVAL ${bucketConfig.bucketSize}) as bucket_time,
                            avg(value) as avg_value
                        FROM sensor_readings
                        ${whereClause}
                        GROUP BY device_id, reading_type, bucket_time
                        ORDER BY device_id, reading_type, bucket_time ASC
                    )
                    GROUP BY device_id, reading_type
                `;
            } else {
                // For short time ranges, get individual readings (reversed for oldest-first)
                query = `
                    SELECT
                        device_id,
                        reading_type,
                        groupArray(${pointsPerDevice})(value) as values,
                        groupArray(${pointsPerDevice})(timestamp) as timestamps
                    FROM (
                        SELECT device_id, reading_type, value, timestamp
                        FROM sensor_readings
                        ${whereClause}
                        ORDER BY device_id, reading_type, timestamp DESC
                    )
                    GROUP BY device_id, reading_type
                `;
            }

            const result = await this.client.query({ query, format: 'JSONEachRow', query_params });
            const rows = await result.json();

            const sparklineData = {};

            for (const row of rows) {
                const deviceId = row.device_id;

                if (!sparklineData[deviceId]) {
                    sparklineData[deviceId] = {};
                }

                // For non-bucketed queries, reverse to get oldest-first for charts
                const values = bucketConfig.useBuckets ? row.values : row.values.reverse();
                const rawTimestamps = bucketConfig.useBuckets ? row.timestamps : row.timestamps.reverse();

                // Convert timestamps to ISO format with UTC indicator
                const timestamps = rawTimestamps.map(ts => this._toISOString(ts));

                sparklineData[deviceId][row.reading_type] = {
                    values,
                    timestamps
                };
            }

            return sparklineData;

        } catch (error) {
            console.error('Failed to query sparkline data:', error.message);
            throw error;
        }
    }

    /**
     * Decide whether a sparkline/history query returns raw points or time buckets.
     *
     * 'all' has no time filter, so it is always bucketed (weekly). Returning raw
     * points for 'all' makes ClickHouse sort the whole table (network sparklines)
     * or ship every reading a sensor ever sent (detail charts). See
     * wesense-docs/architecture/respiro-query-performance.md.
     *
     * Units match _parseTimeRange: m = minutes, M = months.
     */
    _getSparklineBucketConfig(timeRange) {
        if (timeRange === 'all') {
            return { useBuckets: true, bucketSize: '1 WEEK' };
        }

        const match = timeRange.match(/^(\d+)([mhdwMy])$/);
        if (!match) {
            throw new Error(`Unsupported time range '${timeRange}': use a number with m, h, d, w, M or y (e.g. 30m, 24h, 7d, 1y), or 'all'`);
        }

        const value = parseInt(match[1]);
        const unit = match[2];

        // Convert to hours for comparison
        const hoursPerUnit = { m: 1 / 60, h: 1, d: 24, w: 168, M: 720, y: 8760 };
        const totalHours = value * hoursPerUnit[unit];

        if (totalHours <= 24) {
            // 24h or less: use raw data points
            return { useBuckets: false, bucketSize: null };
        } else if (totalHours <= 168) {
            // Up to 1 week: 2-hour buckets (~84 points max)
            return { useBuckets: true, bucketSize: '2 HOUR' };
        } else if (totalHours <= 720) {
            // Up to 1 month: 6-hour buckets (~120 points max)
            return { useBuckets: true, bucketSize: '6 HOUR' };
        } else if (totalHours <= 2160) {
            // Up to 3 months: daily buckets (~90 points max)
            return { useBuckets: true, bucketSize: '1 DAY' };
        } else {
            // Over 3 months: weekly buckets
            return { useBuckets: true, bucketSize: '1 WEEK' };
        }
    }

    async queryHistoricalData(deviceId, readingType, timeRange = '24h') {
        if (!this.connected || !this.client) {
            return [];
        }

        try {
            const interval = this._parseTimeRange(timeRange);
            const timeFilter = interval ? `AND timestamp > now() - INTERVAL ${interval}` : '';

            // Use bucketing for longer time ranges to improve performance
            const bucketConfig = this._getSparklineBucketConfig(timeRange);

            let query;
            if (bucketConfig.useBuckets) {
                // Use aggregated buckets for longer time ranges
                query = `
                    SELECT
                        toStartOfInterval(timestamp, INTERVAL ${bucketConfig.bucketSize}) as timestamp,
                        avg(value) as value,
                        argMax(unit, timestamp) as unit
                    FROM sensor_readings
                    WHERE device_id = {deviceId:String}
                      AND reading_type = {readingType:String}
                      ${timeFilter}
                      -- named table: a bare value here would mean the average above
                      AND ${sameSetting('sensor_readings')}
                    GROUP BY timestamp
                    ORDER BY timestamp ASC
                `;
            } else {
                // Use raw data for short time ranges
                query = `
                    SELECT timestamp, value, unit
                    FROM sensor_readings
                    WHERE device_id = {deviceId:String}
                      AND reading_type = {readingType:String}
                      ${timeFilter}
                      AND ${SAME_SETTING}
                    ORDER BY timestamp ASC
                `;
            }

            const result = await this.client.query({
                query,
                format: 'JSONEachRow',
                query_params: { deviceId, readingType }
            });

            const rows = await result.json();

            // Convert timestamps to ISO format with UTC indicator
            return rows.map(row => ({
                ...row,
                timestamp: this._toISOString(row.timestamp)
            }));

        } catch (error) {
            console.error(`Failed to query history for ${deviceId}/${readingType}:`, error.message);
            throw error;
        }
    }

    /**
     * Query aggregated historical data across multiple devices
     * Groups by time buckets and returns average values
     * @param {string[]} deviceIds - List of device IDs
     * @param {string} readingType - Type of reading (temperature, humidity, etc.)
     * @param {string} timeRange - Time range (1h, 24h, 7d, etc.)
     * @returns {Array} Array of {timestamp, value} objects
     */
    async queryAggregateHistory(deviceIds, readingType, timeRange = '24h') {
        if (!this.connected || !this.client) {
            return [];
        }

        if (!deviceIds || deviceIds.length === 0) {
            return [];
        }

        try {
            const interval = this._parseTimeRange(timeRange);
            const timeFilter = interval ? `AND timestamp > now() - INTERVAL ${interval}` : '';

            // Determine bucket size based on time range
            const bucketSeconds = this._getBucketSize(timeRange);

            // One row per sensor per bucket, so each sensor counts once however often it reports.
            // Pressure and air quality take the median of those, so one faulty sensor cannot drag the figure.
            const useMedian = ['pressure', 'co2', 'pm1_0', 'pm2_5', 'pm10', 'voc_index', 'nox_index'].includes(readingType);
            const combine = useMedian ? 'quantileExactInclusive(0.5)(sensor_avg)' : 'sum(sensor_avg * n) / sum(n)';
            // The last 10 minutes of these are their own final point, so the current figure
            // is the same on every time range.
            const periodStart = `toStartOfInterval(timestamp, INTERVAL ${bucketSeconds} SECOND)`;
            const bucket = useMedian
                ? `if(timestamp > now() - INTERVAL 10 MINUTE, now('UTC'), toDateTime(${periodStart}, 'UTC'))`
                : periodStart;
            const query = `
                SELECT
                    bucket,
                    ${combine} as avg_value,
                    min(sensor_min) as min_value,
                    max(sensor_max) as max_value,
                    sum(n) as count
                FROM (
                    SELECT
                        ${bucket} as bucket,
                        device_id,
                        avg(value) as sensor_avg,
                        min(value) as sensor_min,
                        max(value) as sensor_max,
                        count() as n
                    FROM sensor_readings
                    WHERE device_id IN {deviceIds:Array(String)}
                      AND reading_type = {readingType:String}
                      ${timeFilter}
                      AND ${SAME_SETTING}
                    GROUP BY bucket, device_id
                )
                GROUP BY bucket
                ORDER BY bucket ASC
            `;

            const result = await this.client.query({
                query,
                format: 'JSONEachRow',
                query_params: { deviceIds, readingType }
            });

            const rows = await result.json();

            return rows.map(row => ({
                timestamp: this._toISOString(row.bucket),
                value: parseFloat(row.avg_value),
                min: parseFloat(row.min_value),
                max: parseFloat(row.max_value),
                count: parseInt(row.count)
            }));

        } catch (error) {
            console.error(`Failed to query aggregate history:`, error.message);
            return [];
        }
    }

    /**
     * Query historical comparison data for weather hero
     * Returns temperature at same time yesterday, 24h ago, and same time last week
     * @param {string[]} deviceIds - List of outdoor device IDs
     * @param {string} readingType - Type of reading (default: temperature)
     * @returns {Object} { yesterday, yesterday24hAgo, lastWeek }
     */
    async queryHistoricalComparison(deviceIds, readingType = 'temperature') {
        if (!this.connected || !this.client) {
            return null;
        }

        if (!deviceIds || deviceIds.length === 0) {
            return null;
        }

        try {

            // Query for yesterday at same time (±30 min window), 24h ago, and last week same time (±1 hour)
            const query = `
                SELECT
                    -- Yesterday at same time (±30 min window)
                    avgIf(value,
                        timestamp >= now() - INTERVAL 24 HOUR - INTERVAL 30 MINUTE
                        AND timestamp <= now() - INTERVAL 24 HOUR + INTERVAL 30 MINUTE
                    ) as yesterday_value,

                    -- 24 hours ago (for calculating change)
                    avgIf(value,
                        timestamp >= now() - INTERVAL 24 HOUR - INTERVAL 5 MINUTE
                        AND timestamp <= now() - INTERVAL 24 HOUR + INTERVAL 5 MINUTE
                    ) as ago_24h_value,

                    -- Last week same time (±1 hour window for more data)
                    avgIf(value,
                        timestamp >= now() - INTERVAL 7 DAY - INTERVAL 1 HOUR
                        AND timestamp <= now() - INTERVAL 7 DAY + INTERVAL 1 HOUR
                    ) as last_week_value,

                    -- Current value (last 10 minutes)
                    avgIf(value,
                        timestamp >= now() - INTERVAL 10 MINUTE
                    ) as current_value

                FROM sensor_readings
                WHERE device_id IN {deviceIds:Array(String)}
                  AND reading_type = {readingType:String}
                  AND timestamp > now() - INTERVAL 8 DAY
                  AND ${SAME_SETTING}
            `;

            const result = await this.client.query({
                query,
                format: 'JSONEachRow',
                query_params: { deviceIds, readingType }
            });

            const rows = await result.json();
            if (rows.length === 0) return null;

            const row = rows[0];
            return {
                yesterday: row.yesterday_value ? parseFloat(row.yesterday_value) : null,
                ago24h: row.ago_24h_value ? parseFloat(row.ago_24h_value) : null,
                lastWeek: row.last_week_value ? parseFloat(row.last_week_value) : null,
                current: row.current_value ? parseFloat(row.current_value) : null
            };

        } catch (error) {
            console.error(`Failed to query historical comparison:`, error.message);
            return null;
        }
    }

    /**
     * Generate temperature predictions using diurnal pattern + trend extrapolation
     * @param {string[]} deviceIds - List of outdoor device IDs
     * @param {number} hoursAhead - How many hours to forecast (default: 24)
     * @returns {Object} Predictions with hourly forecasts, tonight/tomorrow summaries
     */
    async queryTemperaturePrediction(deviceIds, hoursAhead = 24) {
        if (!this.connected || !this.client) {
            return null;
        }

        if (!deviceIds || deviceIds.length === 0) {
            return null;
        }

        try {

            // Query 1: Build diurnal curve (average temp for each hour over past 14 days)
            // Query 2: Get current temperature and recent trend
            const query = `
                WITH
                    -- Diurnal curve: average temperature for each hour of day (past 14 days)
                    diurnal AS (
                        SELECT
                            toHour(timestamp) as hour_of_day,
                            avg(value) as avg_temp,
                            stddevPop(value) as std_temp,
                            count() as sample_count
                        FROM sensor_readings
                        WHERE device_id IN {deviceIds:Array(String)}
                          AND reading_type = 'temperature'
                          AND timestamp > now() - INTERVAL 14 DAY
                          AND ${SAME_SETTING}
                        GROUP BY hour_of_day
                        ORDER BY hour_of_day
                    ),
                    -- Current conditions (last 15 minutes)
                    current AS (
                        SELECT
                            avg(value) as current_temp,
                            toHour(now()) as current_hour
                        FROM sensor_readings
                        WHERE device_id IN {deviceIds:Array(String)}
                          AND reading_type = 'temperature'
                          AND timestamp > now() - INTERVAL 15 MINUTE
                          AND ${SAME_SETTING}
                    ),
                    -- Recent trend (compare last hour to 3 hours ago)
                    trend AS (
                        SELECT
                            avgIf(value, timestamp > now() - INTERVAL 1 HOUR) as recent_temp,
                            avgIf(value, timestamp > now() - INTERVAL 4 HOUR AND timestamp < now() - INTERVAL 3 HOUR) as earlier_temp
                        FROM sensor_readings
                        WHERE device_id IN {deviceIds:Array(String)}
                          AND reading_type = 'temperature'
                          AND timestamp > now() - INTERVAL 4 HOUR
                          AND ${SAME_SETTING}
                    )
                SELECT
                    d.hour_of_day,
                    d.avg_temp,
                    d.std_temp,
                    d.sample_count,
                    c.current_temp,
                    c.current_hour,
                    t.recent_temp,
                    t.earlier_temp,
                    -- Calculate trend per hour
                    CASE
                        WHEN t.recent_temp IS NOT NULL AND t.earlier_temp IS NOT NULL
                        THEN (t.recent_temp - t.earlier_temp) / 3.0
                        ELSE 0
                    END as trend_per_hour
                FROM diurnal d
                CROSS JOIN current c
                CROSS JOIN trend t
                ORDER BY d.hour_of_day
            `;

            const result = await this.client.query({
                query,
                format: 'JSONEachRow',
                query_params: { deviceIds }
            });

            const rows = await result.json();
            if (rows.length === 0) return null;

            // Extract diurnal curve and current conditions
            const diurnalCurve = {};
            let currentTemp = null;
            let currentHour = new Date().getHours();
            let trendPerHour = 0;

            for (const row of rows) {
                diurnalCurve[row.hour_of_day] = {
                    avg: parseFloat(row.avg_temp),
                    std: parseFloat(row.std_temp) || 2, // Default 2°C std if not available
                    samples: parseInt(row.sample_count)
                };

                // These are the same for all rows (CROSS JOIN)
                if (row.current_temp != null) {
                    currentTemp = parseFloat(row.current_temp);
                }
                if (row.current_hour != null) {
                    currentHour = parseInt(row.current_hour);
                }
                if (row.trend_per_hour != null) {
                    trendPerHour = parseFloat(row.trend_per_hour);
                }
            }

            // Fill in any missing hours with interpolation
            for (let h = 0; h < 24; h++) {
                if (!diurnalCurve[h]) {
                    // Simple interpolation from neighbors
                    const prev = diurnalCurve[(h + 23) % 24];
                    const next = diurnalCurve[(h + 1) % 24];
                    if (prev && next) {
                        diurnalCurve[h] = {
                            avg: (prev.avg + next.avg) / 2,
                            std: (prev.std + next.std) / 2,
                            samples: 0
                        };
                    }
                }
            }

            // Calculate offset from expected value
            const expectedNow = diurnalCurve[currentHour]?.avg || currentTemp;
            const offset = currentTemp != null ? currentTemp - expectedNow : 0;

            // Generate hourly predictions
            const predictions = [];
            const now = new Date();
            const trendDecay = 0.85; // Trend weakens over time

            for (let h = 0; h <= hoursAhead; h++) {
                const futureHour = (currentHour + h) % 24;
                const futureDate = new Date(now.getTime() + h * 3600 * 1000);

                // Base prediction from diurnal curve + offset
                const basePrediction = (diurnalCurve[futureHour]?.avg || 20) + offset;

                // Add trend adjustment (decays exponentially)
                const trendAdjustment = trendPerHour * h * Math.pow(trendDecay, h);

                // Final prediction
                const prediction = basePrediction + trendAdjustment;

                // Confidence decreases with time
                const confidence = Math.max(0.3, 1 - (h * 0.03));

                // Uncertainty range (widens with time)
                const baseStd = diurnalCurve[futureHour]?.std || 2;
                const uncertainty = baseStd * (1 + h * 0.1);

                predictions.push({
                    hour: h,
                    time: futureDate.toISOString(),
                    hourOfDay: futureHour,
                    temp: Math.round(prediction * 10) / 10,
                    low: Math.round((prediction - uncertainty) * 10) / 10,
                    high: Math.round((prediction + uncertainty) * 10) / 10,
                    confidence: Math.round(confidence * 100) / 100
                });
            }

            // Calculate tonight and tomorrow summaries
            const tonight = this._calculatePeriodSummary(predictions, now, 'tonight');
            const tomorrow = this._calculatePeriodSummary(predictions, now, 'tomorrow');

            // Determine overall trend description
            let trendDescription = 'steady';
            if (trendPerHour > 0.3) trendDescription = 'warming';
            else if (trendPerHour < -0.3) trendDescription = 'cooling';

            return {
                predictions,
                current: currentTemp,
                trendPerHour,
                trendDescription,
                tonight,
                tomorrow,
                generatedAt: new Date().toISOString(),
                dataPoints: rows[0]?.sample_count || 0
            };

        } catch (error) {
            console.error(`Failed to generate temperature prediction:`, error.message);
            return null;
        }
    }

    /**
     * Calculate summary for a time period (tonight or tomorrow)
     */
    _calculatePeriodSummary(predictions, now, period) {
        const currentHour = now.getHours();
        let startHour, endHour;

        if (period === 'tonight') {
            // Tonight: from now until 6am tomorrow
            startHour = 0;
            endHour = Math.min(predictions.length, (24 - currentHour) + 6);
        } else if (period === 'tomorrow') {
            // Tomorrow: 6am to 9pm tomorrow
            const hoursUntilTomorrow6am = (24 - currentHour) + 6;
            startHour = hoursUntilTomorrow6am;
            endHour = hoursUntilTomorrow6am + 15; // Until 9pm
        }

        const periodPredictions = predictions.slice(startHour, endHour);
        if (periodPredictions.length === 0) return null;

        const temps = periodPredictions.map(p => p.temp);
        return {
            low: Math.round(Math.min(...temps)),
            high: Math.round(Math.max(...temps)),
            avg: Math.round(temps.reduce((a, b) => a + b, 0) / temps.length)
        };
    }

    /**
     * Get appropriate bucket size in seconds based on time range
     */
    _getBucketSize(timeRange) {
        const buckets = {
            '10m': 60,       // 1 minute buckets (dashboard current-value refresh)
            '30m': 60,       // 1 minute buckets
            '1h': 60,        // 1 minute buckets
            '2h': 120,       // 2 minute buckets
            '4h': 300,       // 5 minute buckets
            '8h': 600,       // 10 minute buckets
            '24h': 1800,     // 30 minute buckets
            '48h': 3600,     // 1 hour buckets
            '7d': 7200,      // 2 hour buckets
            '30d': 21600,    // 6 hour buckets
            '90d': 86400,    // 1 day buckets
            '1y': 259200,    // 3 day buckets
            '365d': 259200,  // 3 day buckets
            'all': 604800    // 1 week buckets
        };
        return buckets[timeRange] || 1800;
    }

    /**
     * Latest readings with sparkline data and trends merged in.
     * @param {string} timeRange - window for the latest readings ('all' = no limit)
     * @param {string[]|null} deviceIds - restrict to these devices (null = whole network)
     * @param {string} sparklineRange - window for sparklines/trends (defaults to timeRange)
     */
    async queryAverageData(timeRange = '24h', deviceIds = null, sparklineRange = timeRange) {
        this._requireConnection();

        try {
            const [sensorData, sparklineData] = await Promise.all([
                this.queryLatestSensors(timeRange, deviceIds),
                this.querySparklineData(sparklineRange, 48, deviceIds)
            ]);

            // Merge sparkline data and calculate trends
            for (const [deviceId, device] of Object.entries(sensorData)) {
                for (const [readingType, reading] of Object.entries(device.readings)) {
                    const sparkline = sparklineData[deviceId]?.[readingType];

                    if (sparkline && sparkline.values.length >= 2) {
                        reading.sparklineData = sparkline.values;

                        // Calculate trend
                        const latest = sparkline.values[sparkline.values.length - 1];
                        const previous = sparkline.values[0];
                        const diff = latest - previous;

                        // Pressure uses absolute threshold (hPa), others use percentage
                        if (readingType === 'pressure') {
                            // For pressure: 2 hPa change is noticeable, 5+ is significant
                            if (diff > 2) {
                                reading.trend = diff > 5 ? 'Rising Rapidly' : 'Rising';
                            } else if (diff < -2) {
                                reading.trend = diff < -5 ? 'Falling Rapidly' : 'Falling';
                            } else {
                                reading.trend = 'Steady';
                            }
                        } else {
                            // Other metrics use 1% threshold
                            if (latest > previous * 1.01) {
                                reading.trend = 'up';
                            } else if (latest < previous * 0.99) {
                                reading.trend = 'down';
                            } else {
                                reading.trend = 'flat';
                            }
                        }
                    }
                }
            }

            return sensorData;

        } catch (error) {
            console.error('Failed to query average data:', error.message);
            throw error;
        }
    }

    async queryRegionalAggregates(timeRange = '24h', readingType = 'temperature') {
        if (!this.connected || !this.client) {
            console.log('ClickHouse not connected');
            return {};
        }

        try {
            const interval = this._parseTimeRange(timeRange);
            const whereClause = interval ? `WHERE timestamp > now() - INTERVAL ${interval}` : '';

            // Aggregate readings by country + subdivision
            const query = `
                SELECT
                    geo_country,
                    geo_subdivision,
                    reading_type,
                    avg(value) as avg_value,
                    min(value) as min_value,
                    max(value) as max_value,
                    count(DISTINCT device_id) as sensor_count,
                    max(timestamp) as latest_timestamp
                FROM ${shadingReadings(readingType)}
                ${whereClause}
                ${whereClause ? 'AND' : 'WHERE'} reading_type = {readingType:String}
                    AND ${SAME_SETTING}
                    AND geo_country IS NOT NULL
                    AND geo_country != ''
                    AND geo_subdivision IS NOT NULL
                    AND geo_subdivision != ''
                GROUP BY geo_country, geo_subdivision, reading_type
                ORDER BY geo_country, geo_subdivision
            `;

            const result = await this.client.query({
                query,
                format: 'JSONEachRow',
                query_params: { readingType }
            });

            const rows = await result.json();

            // Transform to ISO code format for matching PMTiles: { "NZ-AUK": { ... }, "AU-VIC": { ... } }
            const regionalData = {};

            for (const row of rows) {
                // Create ISO 3166-2 style key (e.g., "NZ-AUK", "AU-VIC", "US-CA")
                const isoCode = `${row.geo_country}-${row.geo_subdivision}`;

                regionalData[isoCode] = {
                    country: row.geo_country,
                    subdivision: row.geo_subdivision,
                    readingType: row.reading_type,
                    avg: row.avg_value,
                    min: row.min_value,
                    max: row.max_value,
                    sensorCount: row.sensor_count,
                    latestTimestamp: this._toISOString(row.latest_timestamp)
                };
            }

            console.log(`Fetched regional aggregates for ${Object.keys(regionalData).length} regions`);
            return regionalData;

        } catch (error) {
            console.error('Failed to query regional aggregates:', error.message);
            return {};
        }
    }

    async queryAllDevices() {
        this._requireConnection();

        try {
            // One row per device from wesense.sensor_latest (migration 011): device
            // details from its most recent reading of any type, plus latest
            // temperature and humidity. No scan of sensor_readings.
            const query = `
                SELECT
                    device_id,
                    argMax(l_node_name, l_ts) as node_name,
                    argMax(l_deployment_location, l_ts) as deployment_location,
                    argMax(l_latitude, l_ts) as latitude,
                    argMax(l_longitude, l_ts) as longitude,
                    argMax(l_geo_country, l_ts) as geo_country,
                    argMax(l_geo_subdivision, l_ts) as geo_subdivision,
                    argMax(l_board_model, l_ts) as board_model,
                    argMax(l_data_source, l_ts) as data_source,
                    any(dt.deployment_type) as deployment_type,
                    any(dt.deployment_type_source) as deployment_type_source,
                    argMax(l_node_info, l_ts) as node_info,
                    argMax(l_node_info_url, l_ts) as node_info_url,
                    max(l_ts) as last_seen,
                    sum(l_count) as reading_count,
                    anyIf(l_value, reading_type = 'temperature') as temperature,
                    anyIf(l_value, reading_type = 'humidity') as humidity,
                    maxIf(l_ts, reading_type = 'temperature') as temperature_timestamp,
                    maxIf(l_ts, reading_type = 'humidity') as humidity_timestamp
                FROM (
                    SELECT
                        device_id,
                        reading_type,
                        max(latest_timestamp) as l_ts,
                        sum(reading_count) as l_count,
                        argMaxMerge(value) as l_value,
                        argMaxMerge(node_name) as l_node_name,
                        argMaxMerge(deployment_location) as l_deployment_location,
                        argMaxMerge(latitude) as l_latitude,
                        argMaxMerge(longitude) as l_longitude,
                        argMaxMerge(geo_country) as l_geo_country,
                        argMaxMerge(geo_subdivision) as l_geo_subdivision,
                        argMaxMerge(board_model) as l_board_model,
                        argMaxMerge(data_source) as l_data_source,
                        argMaxMerge(node_info) as l_node_info,
                        argMaxMerge(node_info_url) as l_node_info_url
                    FROM wesense.sensor_latest
                    GROUP BY device_id, reading_type
                ) AS latest
                LEFT JOIN wesense.device_deployment_types AS dt USING (device_id)
                GROUP BY device_id
                ORDER BY last_seen DESC
            `;

            const result = await this.client.query({ query, format: 'JSONEachRow' });
            const rows = await result.json();

            const devices = rows.map(row => ({
                deviceId: row.device_id,
                name: row.node_name || row.deployment_location || row.device_id,
                latitude: row.latitude,
                longitude: row.longitude,
                geo_country: row.geo_country,
                geo_subdivision: row.geo_subdivision,
                board_model: row.board_model,
                data_source: row.data_source,
                deployment_type: row.deployment_type,
                deployment_type_source: row.deployment_type_source,
                node_info: row.node_info,
                node_info_url: row.node_info_url,
                last_seen: this._toISOString(row.last_seen),
                reading_count: row.reading_count,
                temperature: row.temperature !== 0 ? row.temperature : null,
                humidity: row.humidity !== 0 ? row.humidity : null,
                temperature_timestamp: row.temperature_timestamp ? this._toISOString(row.temperature_timestamp) : null,
                humidity_timestamp: row.humidity_timestamp ? this._toISOString(row.humidity_timestamp) : null
            }));

            console.log(`Found ${devices.length} total devices in ClickHouse`);
            return devices;

        } catch (error) {
            console.error('Failed to query all devices:', error.message);
            throw error;
        }
    }

    _parseTimeRange(timeRange) {
        // Convert formats like "30m", "24h", "7d", "1w", "1y" to ClickHouse interval
        // "all" returns null to indicate no time filter
        if (timeRange === 'all') {
            return null;
        }

        // Handle minute format (e.g., "30m" for 30 minutes)
        const minuteMatch = timeRange.match(/^(\d+)m$/);
        if (minuteMatch) {
            return `${parseInt(minuteMatch[1])} MINUTE`;
        }

        const match = timeRange.match(/^(\d+)([hdwMy])$/);
        if (!match) {
            return '24 HOUR';
        }

        const value = parseInt(match[1]);
        const unit = match[2];

        const units = {
            'h': 'HOUR',
            'd': 'DAY',
            'w': 'WEEK',
            'M': 'MONTH',
            'y': 'YEAR'
        };

        return `${value} ${units[unit] || 'HOUR'}`;
    }

    _getDefaultUnit(readingType) {
        const units = {
            'temperature': '°C',
            'humidity': '%',
            'pressure': 'hPa',
            'co2': 'ppm',
            'pm1_0': 'µg/m³',
            'pm2_5': 'µg/m³',
            'pm10': 'µg/m³',
            'voc_index': 'index',
            'nox_index': 'index',
            'altitude': 'm',
            'battery_level': '%',
            'voltage': 'V'
        };
        return units[readingType] || '';
    }

    _toISOString(timestamp) {
        // Convert ClickHouse timestamp "2025-12-01 03:52:53.000" to ISO format "2025-12-01T03:52:53.000Z"
        if (!timestamp) return null;
        if (typeof timestamp === 'string') {
            // Replace space with T and add Z for UTC
            return timestamp.replace(' ', 'T') + 'Z';
        }
        return timestamp;
    }

    _statsRangeToInterval(range) {
        const map = { '1h': 'INTERVAL 1 HOUR', '24h': 'INTERVAL 24 HOUR', '7d': 'INTERVAL 7 DAY', 'all': 'INTERVAL 100 YEAR' };
        return map[range] || map['1h'];
    }

    _statsRangeToMinutes(range) {
        const map = { '1h': 60, '24h': 1440, '7d': 10080 };
        return map[range] || map['1h'];
    }

    /**
     * Direct query method for RegionService and other services
     * @param {Object} options - Query options { query, query_params, format }
     * @returns {Promise<Object>} Query result object with json() method
     */
    async query(options) {
        if (!this.connected || !this.client) {
            throw new Error('ClickHouse not connected');
        }
        return this.client.query(options);
    }

    /**
     * Execute a command (INSERT, ALTER, etc.)
     * @param {Object} options - Command options { query, query_params }
     * @returns {Promise<void>}
     */
    async command(options) {
        if (!this.connected || !this.client) {
            throw new Error('ClickHouse not connected');
        }
        return this.client.command(options);
    }

    /**
     * Query comparison data for dashboard "vs yesterday" badges
     * Compares current values with 1 hour ago, yesterday same time, and week average
     * @param {string[]} deviceIds - List of device IDs to aggregate
     * @param {string[]} readingTypes - List of reading types to compare
     * @returns {Object} Comparison data per reading type
     */
    async queryComparisonData(deviceIds = [], readingTypes = ['temperature', 'humidity', 'pressure', 'co2', 'pm2_5', 'pm10', 'pm1_0', 'voc_index', 'nox_index']) {
        if (!this.connected || !this.client) {
            return {};
        }

        if (deviceIds.length === 0) {
            return {};
        }

        try {
            const comparison = {};

            // Query each reading type separately for reliability
            for (const readingType of readingTypes) {
                try {
                    const query = `
                        SELECT
                            avg(if(timestamp > now() - INTERVAL 1 HOUR, value, NULL)) as current_avg,
                            avg(if(timestamp > now() - INTERVAL 2 HOUR AND timestamp <= now() - INTERVAL 1 HOUR, value, NULL)) as hour_ago_avg,
                            avg(if(timestamp > now() - INTERVAL 25 HOUR AND timestamp <= now() - INTERVAL 23 HOUR, value, NULL)) as yesterday_avg,
                            avg(value) as week_avg,
                            min(value) as week_min,
                            max(value) as week_max,
                            min(if(timestamp > toStartOfDay(now()), value, NULL)) as today_min,
                            max(if(timestamp > toStartOfDay(now()), value, NULL)) as today_max
                        FROM sensor_readings
                        WHERE device_id IN {deviceIds:Array(String)}
                          AND reading_type = {readingType:String}
                          AND timestamp > now() - INTERVAL 7 DAY
                          AND ${SAME_SETTING}
                    `;

                    const result = await this.client.query({
                        query,
                        format: 'JSONEachRow',
                        query_params: { deviceIds, readingType }
                    });

                    const rows = await result.json();

                    if (rows.length > 0) {
                        const row = rows[0];

                        // Helper to parse float without treating 0 as null
                        const safeParseFloat = (val) => {
                            const parsed = parseFloat(val);
                            return isNaN(parsed) ? null : parsed;
                        };

                        const current = safeParseFloat(row.current_avg);
                        const hourAgo = safeParseFloat(row.hour_ago_avg);
                        const yesterday = safeParseFloat(row.yesterday_avg);
                        const weekAvg = safeParseFloat(row.week_avg);

                        comparison[readingType] = {
                            current: current,
                            hourAgo: hourAgo,
                            hourAgoDiff: (current !== null && hourAgo !== null) ? current - hourAgo : null,
                            yesterday: yesterday,
                            yesterdayDiff: (current !== null && yesterday !== null) ? current - yesterday : null,
                            weekAvg: weekAvg,
                            weekDiff: (current !== null && weekAvg !== null) ? current - weekAvg : null,
                            todayMin: safeParseFloat(row.today_min),
                            todayMax: safeParseFloat(row.today_max),
                            weekMin: safeParseFloat(row.week_min),
                            weekMax: safeParseFloat(row.week_max)
                        };
                    }
                } catch (innerError) {
                    console.error(`[queryComparisonData] Error querying ${readingType}:`, innerError.message);
                }
            }

            return comparison;

        } catch (error) {
            console.error('[queryComparisonData] Failed:', error.message);
            return {};
        }
    }

    /**
     * Effective deployment type per device (the device's own reported type, or the
     * deployment classifier's), from the wesense.device_deployment_types view
     * (migration 010). One small row per device; no scan of sensor_readings.
     * @param {string[]|null} deviceIds - restrict to these devices (null = whole network)
     */
    async queryDeviceDeploymentTypes(deviceIds = null) {
        this._requireConnection();

        const query = `
            SELECT device_id, deployment_type, deployment_type_source,
                   classified_node_name, classified_latitude, classified_longitude
            FROM wesense.device_deployment_types
            ${deviceIds ? 'WHERE device_id IN {deviceIds:Array(String)}' : ''}
        `;
        const result = await this.client.query({
            query,
            format: 'JSONEachRow',
            query_params: deviceIds ? { deviceIds } : {}
        });
        const deploymentTypes = {};
        for (const row of await result.json()) {
            deploymentTypes[row.device_id] = row;
        }
        return deploymentTypes;
    }

    /**
     * Query network-wide statistics for the Stats tab
     * Single efficient query using countDistinctIf for all metrics
     */
    async queryNetworkStats(range = '1h') {
        if (!this.connected || !this.client) {
            return null;
        }

        try {
            const interval = this._statsRangeToInterval(range);
            const isAll = range === 'all';
            const intervalMinutes = isAll ? null : this._statsRangeToMinutes(range);

            // Whole-history figures come from the daily rollup (migration 012), not a scan
            // of sensor_readings. Windowed figures read only the window.
            const allTimeQuery = `
                SELECT
                    uniqExactMerge(devices) as total_devices,
                    sum(reading_count) as total_readings_all_time,
                    uniqExactIf(geo_country, geo_country != '') as countries,
                    uniqExactIf(concat(geo_country, '-', geo_subdivision), geo_country != '' AND geo_subdivision != '') as regions,
                    uniqExact(reading_type) as reading_types,
                    max(latest_timestamp) as latest_reading,
                    dateDiff('minute', toDateTime(min(day)), now()) + 1 as minutes_since_first
                FROM stats_daily
            `;

            const windowQuery = `
                SELECT
                    uniqExact(device_id) as active_devices,
                    count() as readings_in_range,
                    uniqExact(reading_type) as reading_types_active
                FROM sensor_readings
                WHERE timestamp > now() - ${interval}
            `;

            const sourceQuery = isAll ? `
                SELECT
                    data_source,
                    argMaxMerge(data_source_name) as data_source_name,
                    uniqExactMerge(devices) as device_count
                FROM stats_daily
                WHERE data_source != ''
                GROUP BY data_source
                ORDER BY device_count DESC
            ` : `
                SELECT
                    data_source,
                    argMax(data_source_name, timestamp) as data_source_name,
                    uniqExact(device_id) as device_count
                FROM sensor_readings
                WHERE timestamp > now() - ${interval} AND data_source != ''
                GROUP BY data_source
                ORDER BY device_count DESC
            `;

            const [allTimeResult, windowResult, sourceResult] = await Promise.all([
                this.client.query({ query: allTimeQuery, format: 'JSONEachRow' }),
                isAll ? null : this.client.query({ query: windowQuery, format: 'JSONEachRow' }),
                this.client.query({ query: sourceQuery, format: 'JSONEachRow' })
            ]);

            const allTimeRows = await allTimeResult.json();
            const windowRows = isAll ? null : await windowResult.json();
            const sourceRows = await sourceResult.json();

            if (allTimeRows.length === 0) return null;

            const row = allTimeRows[0];
            const totalDevices = parseInt(row.total_devices);
            const totalReadings = parseInt(row.total_readings_all_time);
            const inRange = isAll
                ? { active_devices: totalDevices, readings_in_range: totalReadings, reading_types_active: parseInt(row.reading_types), minutes: parseInt(row.minutes_since_first) }
                : { ...windowRows[0], minutes: intervalMinutes };
            const dataSources = {};
            for (const src of sourceRows) {
                dataSources[src.data_source] = {
                    devices: parseInt(src.device_count),
                    name: src.data_source_name || src.data_source,
                };
            }

            return {
                range,
                total_devices: totalDevices,
                active_devices: parseInt(inRange.active_devices),
                readings_in_range: parseInt(inRange.readings_in_range),
                readings_per_minute: Math.round(parseInt(inRange.readings_in_range) / inRange.minutes * 10) / 10,
                data_sources: dataSources,
                coverage: {
                    countries: parseInt(row.countries),
                    regions: parseInt(row.regions)
                },
                reading_types_active: parseInt(inRange.reading_types_active),
                latest_reading: this._toISOString(row.latest_reading),
                total_readings_all_time: totalReadings
            };

        } catch (error) {
            console.error('Failed to query network stats:', error.message);
            return null;
        }
    }

    /**
     * Query contribution breakdown: local ingesters vs P2P data
     * Groups by received_via and data_source
     */
    async queryContribution(range = '1h') {
        if (!this.connected || !this.client) {
            return null;
        }

        try {
            const interval = this._statsRangeToInterval(range);
            const isAll = range === 'all';
            // 'all' reads the daily rollup (migration 012); windows read only the window.
            const query = isAll ? `
                SELECT
                    received_via,
                    data_source,
                    argMaxMerge(data_source_name) as data_source_name,
                    uniqExactMerge(devices) as device_count,
                    sum(reading_count) as reading_count
                FROM stats_daily
                GROUP BY received_via, data_source
                ORDER BY received_via, device_count DESC
            ` : `
                SELECT
                    received_via,
                    data_source,
                    argMax(data_source_name, timestamp) as data_source_name,
                    uniqExact(device_id) as device_count,
                    count() as reading_count
                FROM sensor_readings
                WHERE timestamp > now() - ${interval}
                GROUP BY received_via, data_source
                ORDER BY received_via, device_count DESC
            `;

            const result = await this.client.query({ query, format: 'JSONEachRow' });
            const rows = await result.json();

            const contribution = {
                local: {},
                p2p: {}
            };
            for (const row of rows) {
                const via = row.received_via === 'p2p' ? 'p2p' : 'local';
                contribution[via][row.data_source] = {
                    devices: parseInt(row.device_count),
                    readings: parseInt(row.reading_count),
                    name: row.data_source_name || row.data_source,
                };
            }

            return contribution;

        } catch (error) {
            console.error('Failed to query contribution:', error.message);
            return null;
        }
    }

    /**
     * Query contribution breakdown by reading type for My Contribution / P2P cards
     * Returns per-reading-type device count, reading count, and time coverage percentage
     */
    async queryContributionByType(range = '1h') {
        if (!this.connected || !this.client) {
            return null;
        }

        try {
            const interval = this._statsRangeToInterval(range);
            const isAll = range === 'all';

            // Slot size and total slots vary by range for coverage calculation
            // For 'all': use 1-day slots, compute total from earliest reading
            const slotConfig = {
                '1h':  { slot: 'INTERVAL 5 MINUTE',  totalSlots: 12 },
                '24h': { slot: 'INTERVAL 15 MINUTE', totalSlots: 96 },
                '7d':  { slot: 'INTERVAL 1 HOUR',    totalSlots: 168 },
                'all': { slot: 'INTERVAL 1 DAY',     totalSlots: null }
            };
            const { slot } = slotConfig[range] || slotConfig['1h'];
            let { totalSlots } = slotConfig[range] || slotConfig['1h'];

            // For 'all', we need to compute totalSlots from the data
            if (isAll) {
                const spanQuery = `SELECT dateDiff('day', min(day), today()) + 1 as total_days FROM stats_daily`;
                const spanResult = await this.client.query({ query: spanQuery, format: 'JSONEachRow' });
                const spanRows = await spanResult.json();
                totalSlots = spanRows.length > 0 ? parseInt(spanRows[0].total_days) || 1 : 1;
            }

            // Query A: per-reading-type coverage for local and p2p
            // 'all' reads the daily rollup (migration 012), one slot per day; windows read only the window.
            const typeQuery = isAll ? `
                SELECT
                    received_via,
                    reading_type,
                    uniqExactMerge(devices) as device_count,
                    sum(reading_count) as reading_count,
                    uniqExact(day) as active_slots
                FROM stats_daily
                GROUP BY received_via, reading_type
                ORDER BY received_via, reading_count DESC
            ` : `
                SELECT
                    received_via,
                    reading_type,
                    uniqExact(device_id) as device_count,
                    count() as reading_count,
                    uniqExact(toStartOfInterval(timestamp, ${slot})) as active_slots
                FROM sensor_readings
                WHERE timestamp > now() - ${interval}
                GROUP BY received_via, reading_type
                ORDER BY received_via, reading_count DESC
            `;

            // Query B: all-time known reading types (for showing missing types)
            const allTypesQuery = `
                SELECT DISTINCT reading_type FROM stats_daily
            `;

            const [typeResult, allTypesResult] = await Promise.all([
                this.client.query({ query: typeQuery, format: 'JSONEachRow' }),
                this.client.query({ query: allTypesQuery, format: 'JSONEachRow' })
            ]);

            const typeRows = await typeResult.json();
            const allTypesRows = await allTypesResult.json();

            // Canonical reading types — union with all-time DB types
            const canonicalTypes = [
                'temperature', 'humidity', 'pressure', 'co2',
                'pm1_0', 'pm2_5', 'pm10',
                'voc_index', 'nox_index',
            ];
            const dbTypes = allTypesRows.map(r => r.reading_type).filter(Boolean);
            const allReadingTypes = [...new Set([...canonicalTypes, ...dbTypes])];

            const byType = { local: {}, p2p: {} };
            for (const row of typeRows) {
                const via = row.received_via === 'p2p' ? 'p2p' : 'local';
                const coveragePct = Math.min(100, Math.round((parseInt(row.active_slots) / totalSlots) * 100));
                byType[via][row.reading_type] = {
                    devices: parseInt(row.device_count),
                    readings: parseInt(row.reading_count),
                    coverage_pct: coveragePct
                };
            }

            return {
                by_type: byType,
                all_reading_types: allReadingTypes
            };

        } catch (error) {
            console.error('Failed to query contribution by type:', error.message);
            return null;
        }
    }

    isConnected() {
        return this.connected;
    }

    async disconnect() {
        if (this.client) {
            await this.client.close();
            this.connected = false;
            console.log('ClickHouse client disconnected');
        }
    }
}

module.exports = ClickHouseClient;
