package com.streamingsys.model.domain;

import com.streamingsys.events.Event;

import java.util.ArrayList;
import java.util.List;

public abstract class Aggregate {
	protected List<Event> pendingEvents = new ArrayList<>();
}
