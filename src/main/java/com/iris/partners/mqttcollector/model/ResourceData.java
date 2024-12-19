package com.iris.partners.mqttcollector.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

public class ResourceData {

    public static final String REESOURCE_CHANNEL = "RESOURCE-SYNC";

    public enum TypeEnum{
        CREATE("CREATE"),UPDATE("UPDATE"),DELETE("DELETE");

        private String value;

        TypeEnum(String value) {
            this.value = value;
        }

        @Override
        @JsonValue
        public String toString() {
            return String.valueOf(value);
        }

        @JsonCreator
        public static ResourceData.TypeEnum fromValue(String text) {
            for (ResourceData.TypeEnum b : ResourceData.TypeEnum.values()) {
                if (String.valueOf(b.value).equals(text)) {
                    return b;
                }
            }
            return null;
        }
    }

    private TypeEnum type = null;

    private String key = null;
    private Integer resourceId = null;
    private ResourceMessage message = null;


    public ResourceData(){

    }

    public ResourceData(TypeEnum type, String key, Integer resourceId, ResourceMessage message ){
        this.type = type;
        this.key = key;
        this.resourceId = resourceId;
        this.message = message;
    }

    public TypeEnum getType() {
        return type;
    }

    public void setType(TypeEnum type) {
        this.type = type;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public Integer getResourceId() {
        return resourceId;
    }

    public void setResourceId(Integer resourceId) {
        this.resourceId = resourceId;
    }

    public ResourceMessage getMessage() {
        return message;
    }

    public void setMessage(ResourceMessage message) {
        this.message = message;
    }

    @Override
    public String toString() {
        return "ResourceData{" +
                "type=" + type +
                ", key='" + key + '\'' +
                ", resourceId=" + resourceId +
                ", message=" + message +
                '}';
    }
}
