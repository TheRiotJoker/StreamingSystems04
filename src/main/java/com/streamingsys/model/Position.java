package com.streamingsys.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class Position implements Serializable, Comparable<Position> {
	private float x;
	private float y;
	
	private static final ObjectMapper MAPPER = new ObjectMapper();
	
	@Override
	public int compareTo(Position o) {
		if(o.x == x) {
			return Float.compare(y, o.y);
		} else {
			return Float.compare(x, o.x);
		}
	}
	
	public Position add(Position o) {
		float xNew = this.x + o.x;
		float yNew = this.y + o.y;
		return new Position(xNew, yNew);
	}
	
	@JsonIgnore
	public boolean isZero() {
		return x == 0 && y == 0;
	}
	
	
	public String toString() {
		try {
			return MAPPER.writeValueAsString(this);
		} catch (JsonProcessingException e) {
			throw new RuntimeException(e);
		}
	}
}
