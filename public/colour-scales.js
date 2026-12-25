// The one definition of the temperature and pressure colours, used by the map (browser)
// and by the animation renderer (Node). Each entry is [upper bound inclusive, colour].
(function (scales) {
    if (typeof module === 'object') module.exports = scales;
    else window.ColourScales = scales;
})({
    temperature: [
        [-80, '#F2F2F2'], [-70, '#9FAEB5'], [-60, '#6A5ACD'], [-50, '#4B0082'], [-40, '#00008B'],
        [-30, '#0047AB'], [-20, '#1E90FF'], [-10, '#00BFFF'], [-5, '#87CEEB'], [0, '#E0FFFF'],
        [5, '#006400'], [10, '#228B22'], [15, '#32CD32'], [20, '#ADFF2F'], [25, '#FFFF00'],
        [30, '#FFD700'], [35, '#FFA500'], [40, '#FF8C00'], [42, '#FF4500'], [44, '#FF0000'],
        [46, '#8B0000'], [48, '#800000'], [50, '#200000'], [52, '#993399'], [54, '#FF00FF'],
        [56, '#FF1493'], [58, '#FF69B4'], [60, '#FFC0CB']
    ],
    // hPa at sea level
    pressure: [
        [980, '#e74c3c'], [1000, '#f39c12'], [1020, '#2ecc71'], [1040, '#5dade2'], [Infinity, '#3498db']
    ],
    colourFor(metric, value) {
        const scale = this[metric];
        return (scale.find(([upper]) => value <= upper) || scale[scale.length - 1])[1];
    },
    legend(metric) {
        const scale = this[metric];
        return scale.map(([upper, color], i) => ({
            value: upper === Infinity ? `>${scale[i - 1][0]}` : (metric === 'pressure' && i === 0 ? `<${upper}` : `${upper}`),
            color
        }));
    }
});
