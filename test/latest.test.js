const test = require('node:test');
const assert = require('node:assert');
const ClickHouseClient = require('../src/clickhouse-client');

test('board and firmware come from the newest reading, not the first type listed', async () => {
    const rows = [
        { device_id: 'd', reading_type: 'battery_level', latest_timestamp: '2026-11-01 00:00:00', board_model: 'Old board', firmware_version: null },
        { device_id: 'd', reading_type: 'co2', latest_timestamp: '2026-12-01 00:00:00', board_model: 'New board', firmware_version: 'v2' },
    ];
    const client = new ClickHouseClient();
    client.connected = true;
    client.client = { query: async () => ({ json: async () => rows }) };
    client.queryDeviceDeploymentTypes = async () => ({});
    const { d } = await client.queryLatestSensors('all');
    assert.strictEqual(d.board_model, 'New board');
    assert.strictEqual(d.firmware_version, 'v2');
});
