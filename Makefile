# ==============================================================================
# Sakarya Üniversitesi - İşletim Sistemleri Dönem Projesi
# Çoklu İş Parçacıklı Producer-Consumer Simülasyonu - Makefile
# ==============================================================================

CC       := gcc
CFLAGS   := -Wall -Wextra -pthread -Isrc -Isrc/common
DEPFLAGS := -MMD -MP
LDFLAGS  := -pthread

TARGET    := producer_consumer
SRC_DIR   := src
BUILD_DIR := build

# src/ altındaki tüm .c dosyalarını özyinelemeli olarak bul
rwildcard = $(foreach d,$(wildcard $(1:=/*)),$(call rwildcard,$d,$2) $(filter $(subst *,%,$2),$d))
SRCS := $(strip $(call rwildcard,$(SRC_DIR),*.c))
OBJS := $(patsubst $(SRC_DIR)/%.c,$(BUILD_DIR)/%.o,$(SRCS))
DEPS := $(OBJS:.o=.d)

.PHONY: all clean rebuild

# Varsayılan hedef: çalıştırılabilir dosyayı üret
all: $(TARGET)

# Çalıştırılabilir dosyayı nesne dosyalarından bağla
$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

# .c kaynak dosyalarını build/ altına .o ve .d bağımlılık dosyalarıyla derle
$(BUILD_DIR)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) $(DEPFLAGS) -c $< -o $@

# Otomatik üretilen başlık (.h) bağımlılıklarını dahil et
-include $(DEPS)

# Derleme çıktılarını ve çalıştırılabilir dosyayı temizle
clean:
	rm -rf $(BUILD_DIR) $(TARGET)

# Temizle ve sıfırdan yeniden derle
rebuild: clean all
