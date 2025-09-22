package com.myapp.test.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class Shop {
	@JsonProperty
	long shopId;
	@JsonProperty
	String shopName;
	@JsonProperty
	String shopCategory;
	@JsonProperty
	String owner; 
	public Shop(long shopId, String shopName, String shopCategory,String owner) {
		this.shopId=shopId;
		this.shopCategory=shopCategory;
		this.shopName=shopName;
		this.owner=owner;
	}
}