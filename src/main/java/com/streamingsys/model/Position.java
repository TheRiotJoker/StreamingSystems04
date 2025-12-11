package com.streamingsys.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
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
	
	
	
	public static Position create() {
		
	}
	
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
}
