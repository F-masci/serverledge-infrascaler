package power

// CCFEstimator implements Cloud Carbon Footprint's linear compute model.
//
// P_IT(u) = vCPUs * (min + (max-min)*u) + allocatedGiB * memory
//
// The pinned CCF revision below maps N2 to Cascade Lake (0.69–3.75 W/vCPU).
// Ice Lake (0.77–3.65) is an explicit alternative. We use 0.392 W/GB on
// guest-visible GiB, falling back to used memory if capacity is unavailable.
// The coefficients are imported unchanged, with no local fit or averaging
// across CPU families. EstimatorMeter applies the configured PUE once.
// The custom profile uses node-level endpoints instead of per-vCPU values.
//
// Related methodology: Schneider & Mattia, "Carbon accounting in the Cloud:
// a methodology for allocating emissions across data center users",
// https://arxiv.org/abs/2406.09645. Numeric inputs and interpolation come
// from the CCF implementation, not from Google's allocation paper:
//
//	https://www.cloudcarbonfootprint.org/docs/methodology/
//	https://github.com/cloud-carbon-footprint/cloud-carbon-footprint/blob/f584c549ee358d5980d36513267d007ecd3ee716/packages/gcp/src/lib/MachineTypes.ts#L33
//	https://github.com/cloud-carbon-footprint/cloud-carbon-footprint/blob/f584c549ee358d5980d36513267d007ecd3ee716/packages/gcp/src/domain/GcpFootprintEstimationConstants.ts#L23-L112
//	https://github.com/cloud-carbon-footprint/cloud-carbon-footprint/blob/f584c549ee358d5980d36513267d007ecd3ee716/packages/core/src/compute/ComputeEstimator.ts#L24-L26
//	https://docs.cloud.google.com/compute/docs/general-purpose-machines#n2_series
type CCFEstimator struct{ curveEstimator }

func NewCCFEstimator(cfg Config) (*CCFEstimator, error) {
	e, err := newCurveEstimator(cfg)
	if err != nil {
		return nil, err
	}
	return &CCFEstimator{e}, nil
}

func (e *CCFEstimator) Kind() SourceKind { return SourceCCF }
