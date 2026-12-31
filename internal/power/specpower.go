package power

// SPECpowerEstimator estimates IT power using ten linear segments as in
// Mao et al., "A resource scheduling method for cloud data centers based on
// thermal management", J. Cloud Comput. 12, 84 (2023), Eq. 2.
// https://doi.org/10.1186/s13677-023-00462-2
//
// Calibration: for each published system, divide Average Active Power at
// active idle and each 10% target through 100% by Hardware Threads. Exclude
// the three calibration runs. Average ratios equally per CPU model and round
// each mean once to four decimals. Reproduce from the 17 reports with
// serverledge-experiments/specpower/curves.py and measurements.csv.
// https://www.spec.org/power/docs/SPECpower_ssj2008-Design_ccs.pdf#page=8
//
// The guest busy fraction approximates relative ssj_ops throughput and each
// vCPU is mapped to one thread. The measurements include system RAM.
// These are hardware proxies for Cascade Lake and Ice Lake, not N2 readings.
// https://www.spec.org/power_ssj2008/results/power_ssj2008.html
// Xeon Platinum 8280 (6 results, 112 threads): 00929-00933, 00937.
// https://www.spec.org/power_ssj2008/results/res2019q2/power_ssj2008-20190313-00929.html
// Xeon Platinum 8380 (11 results, 160 threads): 01092-01093, 01096-01097,
// 01100-01102, 01107, 01120, 01145, 01184.
// https://www.spec.org/power_ssj2008/results/res2022q1/power_ssj2008-20211214-01145.html
type SPECpowerEstimator struct{ curveEstimator }

var spec8280 = []CurvePoint{
	{0, 0.4548},
	{0.1, 1.0625},
	{0.2, 1.2679},
	{0.3, 1.4747},
	{0.4, 1.6875},
	{0.5, 1.7693},
	{0.6, 2.0104},
	{0.7, 2.2500},
	{0.8, 2.5580},
	{0.9, 3.0327},
	{1, 3.7277},
}
var spec8380 = []CurvePoint{
	{0, 0.7670},
	{0.1, 1.1852},
	{0.2, 1.3511},
	{0.3, 1.5233},
	{0.4, 1.6864},
	{0.5, 1.8670},
	{0.6, 2.0744},
	{0.7, 2.3477},
	{0.8, 2.7415},
	{0.9, 3.1506},
	{1, 3.6670},
}

func NewSPECpowerEstimator(cfg Config) (*SPECpowerEstimator, error) {
	e, err := newCurveEstimator(cfg)
	if err != nil {
		return nil, err
	}
	// Preserve the legacy custom node-level curve and its explicit RAM term.
	if e.profile.Name != "custom" {
		e.profile.CurvePerVCPU = spec8280
		if e.profile.Name == "gcp:n2-ice-lake" {
			e.profile.CurvePerVCPU = spec8380
		}
		e.memWattsPerGB = 0 // SPEC system power already includes memory.
	}
	return &SPECpowerEstimator{e}, nil
}

func (e *SPECpowerEstimator) Kind() SourceKind { return SourceSPECpower }
