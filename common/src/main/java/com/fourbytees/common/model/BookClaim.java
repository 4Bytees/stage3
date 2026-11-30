package com.fourbytees.common.model;

import java.io.Serializable;

public record BookClaim(String claimantId, long claimedAtMs) implements Serializable {
}
