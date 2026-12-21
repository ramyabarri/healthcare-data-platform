"""Static code lists used by the generator.

Real code systems are used so the data looks like actual claims:
ICD-10 = diagnosis codes, CPT = procedure codes, CARC = denial reason codes.
"""

SPECIALTIES = [
    "Family Medicine", "Internal Medicine", "Pediatrics", "Cardiology",
    "Orthopedics", "Dermatology", "Psychiatry", "Radiology",
    "Emergency Medicine", "Physical Therapy",
]

# plan_type -> (min, max) monthly premium in USD
PLAN_TYPES = {
    "HMO": (250, 450),
    "PPO": (400, 750),
    "EPO": (300, 550),
    "HDHP": (150, 350),
}

DIAGNOSIS_CODES = [  # ICD-10-CM
    "E11.9",    # type 2 diabetes
    "I10",      # hypertension
    "J06.9",    # upper respiratory infection
    "M54.50",   # low back pain
    "Z00.00",   # routine adult exam
    "F32.9",    # depression
    "J45.909",  # asthma
    "K21.9",    # GERD
    "R51.9",    # headache
    "N39.0",    # urinary tract infection
]

PROCEDURE_CODES = [  # CPT
    "99213",  # office visit, established patient
    "99214",  # office visit, moderate complexity
    "99203",  # office visit, new patient
    "80053",  # metabolic panel (lab)
    "85025",  # complete blood count (lab)
    "71046",  # chest X-ray
    "93000",  # ECG
    "36415",  # blood draw
    "97110",  # therapeutic exercise
    "90471",  # immunization
]

DENIAL_REASONS = [  # CARC codes used on real remittances
    "CO-16",   # missing information
    "CO-50",   # not medically necessary
    "CO-97",   # bundled into another service
    "CO-29",   # timely filing limit expired
    "CO-197",  # pre-authorization absent
]

PAYMENT_METHODS = ["EFT", "CHECK"]

# Values that are NOT valid claim statuses (should be quarantined)
INVALID_STATUSES = ["PAYED", "APPROVED", "UNKNOWN"]
