    package com.iris.partners.mqttcollector.model;

    import com.fasterxml.jackson.annotation.JsonProperty;
    import java.util.Objects;
    import org.springframework.validation.annotation.Validated;

    /**
     * 태그 정보
     */
    @Validated
    public class ResourceTag {
    @JsonProperty("parentTagId")
    private Integer parentTagId = null;

    @JsonProperty("tagId")
    private Integer tagId = null;

    @JsonProperty("tagValueId")
    private Integer tagValueId = null;

    @JsonProperty("tag")
    private String tag = null;

    @JsonProperty("value")
    private String value = null;

    @JsonProperty("tagTypeName")
    private String tagTypeName = null;

    @JsonProperty("depth")
    private Integer depth = null;

    @JsonProperty("referenceId")
    private Integer referenceId = null;

    public ResourceTag parentTagId(Integer parentTagId) {
        this.parentTagId = parentTagId;
        return this;
    }

    /**
     * 상위 테그 ID
     * @return parentTagId
     **/

    public Integer getParentTagId() {
        return parentTagId;
    }

    public void setParentTagId(Integer parentTagId) {
        this.parentTagId = parentTagId;
    }

    public ResourceTag tagId(Integer tagId) {
        this.tagId = tagId;
        return this;
    }

    /**
     * 태그 ID
     * @return tagId
     **/
    public Integer getTagId() {
        return tagId;
    }

    public void setTagId(Integer tagId) {
        this.tagId = tagId;
    }

    public ResourceTag tagValueId(Integer tagValueId) {
        this.tagValueId = tagValueId;
        return this;
    }

    /**
     * 태그  벨류 ID
     * @return tagValueId
     **/
    public Integer getTagValueId() {
        return tagValueId;
    }

    public void setTagValueId(Integer tagValueId) {
        this.tagValueId = tagValueId;
    }

    public ResourceTag tag(String tag) {
        this.tag = tag;
        return this;
    }

    /**
     * 테크 명
     * @return tag
     **/
    public String getTag() {
        return tag;
    }

    public void setTag(String tag) {
        this.tag = tag;
    }

    public ResourceTag value(String value) {
        this.value = value;
        return this;
    }

    /**
     * 태크 벨류
     * @return value
     **/
    public String getValue() {
        return value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    public ResourceTag tagTypeName(String tagTypeName) {
        this.tagTypeName = tagTypeName;
        return this;
    }

    /**
     * 태그 유형
     * @return tagTypeName
     **/
    public String getTagTypeName() {
        return tagTypeName;
    }

    public void setTagTypeName(String tagTypeName) {
        this.tagTypeName = tagTypeName;
    }

    public ResourceTag depth(Integer depth) {
        this.depth = depth;
        return this;
    }

    /**
     * 계층 Depth
     * @return depth
     **/
    public Integer getDepth() {
        return depth;
    }

    public void setDepth(Integer depth) {
        this.depth = depth;
    }

    public ResourceTag referenceId(Integer referenceId) {
        this.referenceId = referenceId;
        return this;
    }

    /**
     * 계층 Depth
     * @return referenceId
     **/
    public Integer getReferenceId() {
        return referenceId;
    }

    public void setReferenceId(Integer referenceId) {
        this.referenceId = referenceId;
    }


    @Override
    public boolean equals(Object o) {
        if (this == o) {
        return true;
        }
        if (o == null || getClass() != o.getClass()) {
        return false;
        }
        ResourceTag resourceTag = (ResourceTag) o;
        return Objects.equals(this.parentTagId, resourceTag.parentTagId) &&
            Objects.equals(this.tagId, resourceTag.tagId) &&
            Objects.equals(this.tagValueId, resourceTag.tagValueId) &&
            Objects.equals(this.tag, resourceTag.tag) &&
            Objects.equals(this.value, resourceTag.value) &&
            Objects.equals(this.tagTypeName, resourceTag.tagTypeName) &&
            Objects.equals(this.depth, resourceTag.depth) &&
            Objects.equals(this.referenceId, resourceTag.referenceId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(parentTagId, tagId, tagValueId, tag, value, tagTypeName, depth, referenceId);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("class ResourceTag {\n");

        sb.append("    parentTagId: ").append(toIndentedString(parentTagId)).append("\n");
        sb.append("    tagId: ").append(toIndentedString(tagId)).append("\n");
        sb.append("    tagValueId: ").append(toIndentedString(tagValueId)).append("\n");
        sb.append("    tag: ").append(toIndentedString(tag)).append("\n");
        sb.append("    value: ").append(toIndentedString(value)).append("\n");
        sb.append("    tagTypeName: ").append(toIndentedString(tagTypeName)).append("\n");
        sb.append("    depth: ").append(toIndentedString(depth)).append("\n");
        sb.append("    referenceId: ").append(toIndentedString(referenceId)).append("\n");
        sb.append("}");
        return sb.toString();
    }

    /**
     * Convert the given object to string with each line indented by 4 spaces
     * (except the first line).
     */
    private String toIndentedString(Object o) {
        if (o == null) {
        return "null";
        }
        return o.toString().replace("\n", "\n    ");
    }
}