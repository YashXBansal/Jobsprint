"""Source-only crosswalk from GeoNames Admin2 records to Admin1 records.

This module does not access the database and does not apply curated
Admin1 fallback policies. Parent resolution is based only on exact
GeoNames composite codes.
"""

from collections import defaultdict
from dataclasses import dataclass
from enum import Enum
from typing import Iterable

from app.services.geonames.parsers import Admin1Record, Admin2Record


class Admin2ParentStatus(str, Enum):
    MATCHED = "matched"
    UNMATCHED_ADMIN1 = "unmatched_admin1"
    AMBIGUOUS_ADMIN1 = "ambiguous_admin1"
    SPECIAL_ADMIN1_00 = "special_admin1_00"
    EMPTY_ADMIN1_CODE = "empty_admin1_code"


@dataclass(frozen=True)
class Admin2CrosswalkEntry:
    admin2: Admin2Record
    status: Admin2ParentStatus
    admin1_candidates: tuple[Admin1Record, ...]

    @property
    def resolved_admin1(self) -> Admin1Record | None:
        """Return a parent only when there is exactly one normal match."""
        if (
            self.status is Admin2ParentStatus.MATCHED
            and len(self.admin1_candidates) == 1
        ):
            return self.admin1_candidates[0]

        return None


def build_admin2_admin1_crosswalk(
    admin2_records: Iterable[Admin2Record],
    admin1_records: Iterable[Admin1Record],
) -> tuple[Admin2CrosswalkEntry, ...]:
    """Resolve Admin2 parent candidates using exact CC.ADMIN1 codes.

    Each Admin2 record produces exactly one result, in input order.

    Candidate lists retain multiple matching Admin1 records so that
    ambiguity is reported rather than silently resolved.

    Admin1 code "00" and empty Admin1 codes are classified separately
    and are never treated as normal subdivision matches.

    No name matching, fallback policy, or database lookup is performed.
    """
    admin1_by_code: dict[str, list[Admin1Record]] = defaultdict(list)

    for admin1 in admin1_records:
        admin1_by_code[admin1.code].append(admin1)

    results: list[Admin2CrosswalkEntry] = []

    for admin2 in admin2_records:
        if not admin2.admin1_code:
            results.append(
                Admin2CrosswalkEntry(
                    admin2=admin2,
                    status=Admin2ParentStatus.EMPTY_ADMIN1_CODE,
                    admin1_candidates=(),
                )
            )
            continue

        parent_code = f"{admin2.country_code}.{admin2.admin1_code}"
        candidates = tuple(admin1_by_code.get(parent_code, ()))

        if admin2.admin1_code == "00":
            status = Admin2ParentStatus.SPECIAL_ADMIN1_00
        elif not candidates:
            status = Admin2ParentStatus.UNMATCHED_ADMIN1
        elif len(candidates) == 1:
            status = Admin2ParentStatus.MATCHED
        else:
            status = Admin2ParentStatus.AMBIGUOUS_ADMIN1

        results.append(
            Admin2CrosswalkEntry(
                admin2=admin2,
                status=status,
                admin1_candidates=candidates,
            )
        )

    return tuple(results)