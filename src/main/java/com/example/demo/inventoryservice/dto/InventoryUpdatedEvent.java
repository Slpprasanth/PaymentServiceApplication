package com.example.demo.inventoryservice.dto;


public class InventoryUpdatedEvent {
  private Long orderId;
  private boolean success;
  private String reason;
  public InventoryUpdatedEvent() {}
  public Long getOrderId(){return orderId;} public void setOrderId(Long orderId){this.orderId=orderId;}
  public boolean isSuccess(){return success;} public void setSuccess(boolean success){this.success=success;}
  public String getReason(){return reason;} public void setReason(String reason){this.reason=reason;}
}
