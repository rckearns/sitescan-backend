"""MUSC board of trustees minutes -> pipeline events (text taken from the Feb 13, 2026 minutes layout)."""
from datetime import date

from app.services.pipeline import musc_board as mb

MINUTES = """
MUHA AND MUSC PHYSICAL FACILITIES COMMITTEE: MRS. TERRI BARNES, CHAIR
(Detailed committee minutes attached.)

Item 10.   Other Committee Business.

           None.

Item 11.   MUHA Lease(s) for Approval.

           Mrs. Terri Barnes made a motion to approve the following MUHA leases:
           • Lease renewal for 6,414 square feet of clinical space located at 1280 Hospital Drive, Suite 101, in
              Mount Pleasant, for MUSC Therapeutics Services – Physical and Occupational Therapy Clinic. The
              lease term is seven years totaling $1,958,165.49.
           •   New lease for 2,420 square feet of clinical space located at 1291 Folly Road, Suite 17, in
               Charleston for MUSC Therapeutics Services – Physical and Occupational Therapy Clinic. The lease
               term is seven years totaling $763,006.32.
           •   New lease for 7,950 square feet of clinical space located at 1929 Mount Laurel Court in Florence
               for a MUSC Primary Care Clinic. The lease term is ten years totaling $3,090,410.66.

           Board Action: The motion made by Mrs. Barnes was seconded, voted on, and unanimously carried.

Item 12.   MUHA Property Acquisition(s) for Approval.

           • Property located at 48 Courtenay Drive in Charleston for $4,050,000. The purchase will support
             continued growth within the Charleston market and main campus.

           Board Action: Approved.

Item 18.   MUSC Health Budget Realignment Request(s) for Approval.

           • Replacement of Ashley River Tower CT Equipment and Construction – $2,950,000.00
             Request to fund equipment and installation to replace a CT that failed in ART. Funding Source:
             Swap of funds approved for Charleston – unitary payment.
           • System Installations─$17,000,000 Request to fund additional EPIC and Workday system
             installations. The funding source is a swap of funds approved for Charleston Division strategy.
           • Chester Medical Center Boiler Replacement - $510,000 Request to fund equipment to replace a
             boiler. Funding source is the swap of funds approved for Catawba energy plant upgrades.

           Board Action: Approved.

Item 19.   MUSC Lease(s) for Approval.

           Mr. Bill Martin requested approval of a lease renewal for 140 parking spaces located at
           Line Street and Hagood Avenue in Charleston for employee parking.

           Committee Action: Recommended.
"""

DOC = "https://example.org/MUHA_Minutes_02132026"


def _events():
    return mb.events_from_pages([MINUTES], DOC, date(2026, 2, 13), "MUHA Minutes 02132026")


def test_keeps_new_charleston_lease_purchase_and_building_budget_only():
    titles = [e.title for e in _events()]
    assert len(titles) == 3
    assert any("1291 Folly Road" in t and "New lease" in t for t in titles)
    assert any("48 Courtenay Drive" in t and "Property purchase" in t for t in titles)
    assert any("Ashley River Tower CT" in t for t in titles)
    joined = " ".join(titles)
    for left_out in ("1280 Hospital Drive", "Florence", "EPIC", "Chester", "parking"):
        assert left_out not in joined        # renewal, other markets, software, parking


def test_lease_event_fields():
    ev = next(e for e in _events() if "Folly" in e.title)
    assert ev.source == "musc-board" and ev.stage == "other"
    assert ev.address == "1291 Folly Road, Suite 17"
    assert ev.project_key == "MUSC:1291-folly-road-suite-17"
    assert ev.event_date == date(2026, 2, 13) and ev.source_url == DOC
    assert ev.estimate is None                     # rent total is not a construction value
    assert ev.extra["square_feet"] == 2420
    assert "MUSC Health" in ev.owner
    assert "not a construction contract" in ev.text


def test_purchase_is_land_stage_and_budget_carries_amount():
    evs = _events()
    assert next(e for e in evs if "Courtenay" in e.title).stage == "land"
    assert next(e for e in evs if "CT Equipment" in e.title).estimate == 2950000


def test_same_approval_in_committee_and_board_minutes_is_one_event():
    twice = mb.events_from_pages([MINUTES, MINUTES], DOC, date(2026, 2, 13))
    assert len(twice) == 3


def test_index_lists_board_and_facilities_minutes_only():
    html = """
    <a href="https://files.example.net/asset/1/document_a/MUHA%20Minutes%2002132026?content-disposition=inline">February 13, 2026</a>
    <a href="/-/sm/enterprise/about/leadership/trustees/f/2025/minutes/musc-07-09-2025-facilities-subcommittee-meeting-minutes.pdf">July 9, 2025</a>
    <a href="https://files.example.net/asset/1/document_b/Compensation%20Subcommittee%20Minutes_03242026">March 24, 2026</a>
    <a href="https://files.example.net/asset/1/document_c/MUSC%20Presidential%20Search%20Committee%20Minutes%201104">November 4, 2026</a>
    <a href="/-/sm/enterprise/about/leadership/trustees/f/2021/minutes/muha_minutes_12102021.pdf">December 2021</a>
    <a href="/about/leadership/trustees">Trustees</a>
    """
    docs = mb.parse_meetings_index(html)
    assert [d[1] for d in docs] == [date(2026, 2, 13), date(2025, 7, 9)]
    assert docs[1][0].startswith("https://www.musc.edu/-/sm/")


def test_source_is_registered_and_tracks_documents():
    from app.services.pipeline.job import DOCUMENT_SOURCES, SOURCES
    assert "musc-board" in DOCUMENT_SOURCES
    assert any(s[0] == "musc-board" for s in SOURCES)
