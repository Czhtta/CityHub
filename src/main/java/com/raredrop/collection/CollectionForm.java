package com.raredrop.collection;

import java.time.LocalDateTime;

public record CollectionForm(String name, String cover, String description, Long price, Integer totalSupply,
                             Integer limitPerUser, LocalDateTime beginTime, LocalDateTime endTime) {}
