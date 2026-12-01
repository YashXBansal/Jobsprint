from dataclasses import dataclass, field
from typing import List
import re
from html.parser import HTMLParser
from app.services.job_normalizer import NormalizedJob


class HTMLFilter(HTMLParser):
    def __init__(self):
        super().__init__()
        self.text = []

    def handle_data(self, data):
        self.text.append(data)


def strip_html(html_content: str) -> str:
    if not html_content:
        return ""
    parser = HTMLFilter()
    try:
        parser.feed(html_content)
        return " ".join("".join(parser.text).split())
    except Exception:
        return " ".join(re.sub(r"<[^>]+>", " ", html_content).split())


@dataclass
class EntryLevelResult:
    classification: str  # likely_entry_level, not_entry_level, unknown, needs_review
    confidence: float    # 0.0 to 1.0
    reason: str
    matched_signals: List[str] = field(default_factory=list)


class EntryLevelClassifier:
    """
    Deterministic, explainable general entry-level eligibility classifier
    operating on NormalizedJob instances.
    """

    POSITIVE_PHRASES = [
        "entry-level", "entry level", "new grad", "new graduate", "recent graduate",
        "graduate trainee", "graduate engineer trainee", "fresher", "freshers", "fresh graduate",
        "campus hire", "early career"
    ]

    WEAKER_POSITIVE_PHRASES = [
        "junior", "associate software engineer", "software engineer i", "sde-i", "sde i", "intern"
    ]

    NEGATIVE_SENIORITY_PHRASES = [
        "senior", "sr.", "staff", "principal", "lead", "manager", "director",
        "head", "architect", "vice president", "vp", "chief"
    ]

    @staticmethod
    def classify(job: NormalizedJob) -> EntryLevelResult:
        if not job or not isinstance(job, NormalizedJob):
            return EntryLevelResult(
                classification="unknown",
                confidence=0.0,
                reason="Invalid or missing NormalizedJob provided.",
                matched_signals=[]
            )

        title = job.title or ""
        title_lower = title.lower()

        text_desc = job.description_text or ""
        html_desc = strip_html(job.description_html or "")
        combined_desc = f"{text_desc} {html_desc}".lower()
        combined_text = f"{title_lower} | {combined_desc}"

        matched_signals: List[str] = []

        # 1. Negative seniority checks in title
        negative_matches = []
        for neg in EntryLevelClassifier.NEGATIVE_SENIORITY_PHRASES:
            pattern = rf"\b{re.escape(neg)}\b"
            if re.search(pattern, title_lower):
                negative_matches.append(neg)

        if "associate" in title_lower:
            if any(term in title_lower for term in ["director", "manager", "vp", "vice president", "head", "lead", "principal"]):
                negative_matches.append("associate (senior context)")

        # 2. Positive phrases
        strong_positive_matches = []
        for pos in EntryLevelClassifier.POSITIVE_PHRASES:
            pattern = rf"\b{re.escape(pos)}\b"
            if re.search(pattern, combined_text):
                strong_positive_matches.append(pos)

        weaker_positive_matches = []
        for weak in EntryLevelClassifier.WEAKER_POSITIVE_PHRASES:
            pattern = rf"\b{re.escape(weak)}\b"
            if re.search(pattern, combined_text):
                if weak == "associate" and ("associate director" in title_lower or "associate manager" in title_lower):
                    continue
                weaker_positive_matches.append(weak)

        # 3. Precise candidate professional experience requirement analysis
        # Exclude company-history and team-tenure false positives ("in business for X+ years", "team brings X+ years")
        has_low_exp = bool(
            re.search(r"\b(0\s*[-–]\s*[12]|1\s*[-–]\s*3)\s*(years?|yrs?)\b", combined_desc) or
            re.search(r"\b(no prior experience|no experience required|fresher(s)? eligible)\b", combined_desc)
        )

        has_high_exp = bool(
            re.search(
                r"\b(?:requires?|requiring|must have|minimum(?: of)?|at least|requirements?:?)\s+"
                r"([3-9]|\d{2,})\+?\s*(?:years?|yrs?)\s+(?:of\s+)?(?:[\w-]+\s+){0,3}?(?:experience|exp|development|engineering)\b",
                combined_desc,
            ) or
            re.search(
                r"\b([3-9]|\d{2,})\+?\s*(?:years?|yrs?)\s+(?:of\s+)?(?:[\w-]+\s+){0,3}?(?:experience|exp|development|engineering)\s+"
                r"(?:required|needed|preferred|is required|mandatory)\b",
                combined_desc,
            ) or
            re.search(r"\b([3-9]|\d{2,})\+\s*(?:years?|yrs?)\s+(?:of\s+)?(?:professional|relevant)\s+experience\b", combined_desc) or
            re.search(r"\b([3-9]|\d{2,})\s*(?:to|[-–])\s*([5-9]|\d{2,})\s*(?:years?|yrs?)\s+(?:of\s+)?(?:professional|relevant|software)\s+experience\b", combined_desc)
        )

        has_ambiguous_exp = bool(
            re.search(r"\b2\+\s*(?:years?|yrs?)\s+(?:of\s+)?experience\b", combined_desc) or
            re.search(r"\b2\s*[-–]\s*4\s*(?:years?|yrs?)\s+(?:of\s+)?experience\b", combined_desc)
        )

        if negative_matches:
            matched_signals.extend([f"negative_seniority:{m}" for m in negative_matches])
        if strong_positive_matches:
            matched_signals.extend([f"strong_positive:{m}" for m in strong_positive_matches])
        if weaker_positive_matches:
            matched_signals.extend([f"weaker_positive:{m}" for m in weaker_positive_matches])
        if has_low_exp:
            matched_signals.append("low_experience_requirement")
        if has_high_exp:
            matched_signals.append("high_experience_requirement")
        if has_ambiguous_exp:
            matched_signals.append("ambiguous_experience_requirement")

        # 4. Decision Logic Rules (Evaluating conflicts and weak signals before standalone negative rules)
        if (strong_positive_matches or weaker_positive_matches) and has_high_exp:
            return EntryLevelResult(
                classification="needs_review",
                confidence=0.6,
                reason="Conflicting positive entry-level/junior signals and substantial experience requirements detected.",
                matched_signals=matched_signals
            )

        if negative_matches and not strong_positive_matches and not weaker_positive_matches:
            return EntryLevelResult(
                classification="not_entry_level",
                confidence=0.9,
                reason=f"Matched negative seniority signals in title: {negative_matches}",
                matched_signals=matched_signals
            )

        if has_high_exp and not strong_positive_matches and not weaker_positive_matches and not has_low_exp:
            return EntryLevelResult(
                classification="not_entry_level",
                confidence=0.85,
                reason="Explicit professional experience requirement of 3 or more years indicates non-entry-level.",
                matched_signals=matched_signals
            )

        if has_ambiguous_exp and not strong_positive_matches:
            return EntryLevelResult(
                classification="needs_review",
                confidence=0.65,
                reason="Ambiguous experience requirement (e.g. 2+ years) requires manual review.",
                matched_signals=matched_signals
            )

        if strong_positive_matches or has_low_exp:
            confidence = 0.9 if strong_positive_matches else 0.8
            return EntryLevelResult(
                classification="likely_entry_level",
                confidence=confidence,
                reason=f"Strong positive entry-level signals matched: {strong_positive_matches or ['low_experience_requirement']}",
                matched_signals=matched_signals
            )

        if weaker_positive_matches:
            return EntryLevelResult(
                classification="likely_entry_level",
                confidence=0.75,
                reason=f"Weaker entry-level signals matched: {weaker_positive_matches}",
                matched_signals=matched_signals
            )

        return EntryLevelResult(
            classification="unknown",
            confidence=0.5,
            reason="No clear positive or negative entry-level signals found.",
            matched_signals=[]
        )