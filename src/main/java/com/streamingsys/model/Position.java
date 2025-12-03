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
	
	@Override
	public int compareTo(Position o) {
		if(o.x == x) {
			return Float.compare(y, o.y);
		} else {
			return Float.compare(x, o.x);
		}
	}
	
	public void add(Position o) {
		this.x += o.x;
		this.y += o.y;
	}
	
	@JsonIgnore
	public boolean isZero() {
		return x == 0 && y == 0;
	}
}
