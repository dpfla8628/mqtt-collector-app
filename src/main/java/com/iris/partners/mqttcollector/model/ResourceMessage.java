package com.iris.partners.mqttcollector.model;

import java.util.List;
public class ResourceMessage {

    private Integer parentResourceId = null;
    private Integer resourceId = null;
    private String resourceName = null;
    private Integer resourceTypeId = null;
    private String resourceTypeName = null;
    private String ip = null;
    private String uuid = null;
    private String location = null;
    private List<ResourceTag> tags = null;

    public Integer getParentResourceId() {
        return parentResourceId;
    }

    public void setParentResourceId(Integer parentResourceId) {
        this.parentResourceId = parentResourceId;
    }

    public Integer getResourceId() {
        return resourceId;
    }

    public void setResourceId(Integer resourceId) {
        this.resourceId = resourceId;
    }

    public String getResourceName() {
        return resourceName;
    }

    public void setResourceName(String resourceName) {
        this.resourceName = resourceName;
    }

    public Integer getResourceTypeId() {
        return resourceTypeId;
    }

    public void setResourceTypeId(Integer resourceTypeId) {
        this.resourceTypeId = resourceTypeId;
    }

    public String getResourceTypeName() {
        return resourceTypeName;
    }

    public void setResourceTypeName(String resourceTypeName) {
        this.resourceTypeName = resourceTypeName;
    }

    public String getIp() {
        return ip;
    }

    public void setIp(String ip) {
        this.ip = ip;
    }

    public String getUuid() {
        return uuid;
    }

    public void setUuid(String uuid) {
        this.uuid = uuid;
    }

    public String getLocation() {
        return location;
    }

    public void setLocation(String location) {
        this.location = location;
    }

    public List<ResourceTag> getTags() {
        return tags;
    }

    public void setTags(List<ResourceTag> tags) {
        this.tags = tags;
    }

    @Override
    public String toString() {
        return "ResourceMessage{" +
            "parentResourceId=" + parentResourceId +
            ", resourceId=" + resourceId +
            ", resourceName='" + resourceName + '\'' +
            ", resourceTypeId=" + resourceTypeId +
            ", resourceTypeName='" + resourceTypeName + '\'' +
            ", ip='" + ip + '\'' +
            ", uuid='" + uuid + '\'' +
            ", location='" + location + '\'' +
            ", tags=" + tags +
            '}';
    }
}
