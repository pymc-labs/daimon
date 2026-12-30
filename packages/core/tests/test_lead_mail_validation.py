"""Mail tool models do not preserve caller input in validation errors."""

from __future__ import annotations

import pytest
from daimon.core.lead_intake import LeadDraft, SubmitResult
from daimon.core.lead_intake_service import VerifiedSource
from pydantic import BaseModel, TypeAdapter, ValidationError


@pytest.mark.parametrize("model", [LeadDraft, VerifiedSource, SubmitResult])
def test_mail_tool_model_validation_error_does_not_echo_input(model: type[BaseModel]) -> None:
    marker = "PRIVATE_MAIL_MARKER_8ad1c"
    with pytest.raises(ValidationError) as error:
        model.model_validate({"source": marker, "intake_id": marker})
    assert marker not in str(error.value)
    with pytest.raises(ValidationError) as adapter_error:
        TypeAdapter(model).validate_python({"source": marker, "intake_id": marker})
    assert marker not in str(adapter_error.value)
